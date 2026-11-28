"""Ciclo de recepcion y liberacion de ejecuciones para los workers"""

from abc import ABC, abstractmethod
from contextlib import contextmanager
import logging
import zlib
from uuid import NAMESPACE_URL, uuid5

from src.common.protocol.dto import Entrada, EnvioDatos
from src.common.runtime.apagado import Apagado
from src.middleware.mensajes.rechazos import ENTRADA_ERRORES
from src.middleware.interfaz import OperacionInterrumpida


REGISTRO = logging.getLogger(__name__)


def instancia_de(clave, cantidad):
    """
    Replica (0..cantidad-1) que le toca a una clave, igual en todos los procesos.

    No usa hash() de python pq cambia entre procesos por el PYTHONHASHSEED
    """
    return zlib.crc32(clave.encode("utf-8")) % cantidad


def id_de_salidas(entrega):
    """id_entrada de las salidas de un lote, identifica al lote recibido entero.

    Sale del id_entrada y el indice del lote, asi dos lotes hermanos (mismo id_entrada,
    distinto indice) dan ids distintos. Es deterministico: si reprocesas el mismo lote
    da el mismo id.
    """
    return str(uuid5(NAMESPACE_URL, f"{entrega.id_entrada}:{entrega.indice}"))


def comprobar_apagado(apagado):
    """Corta el trabajo cuando el proceso pidio apagar"""
    if apagado is not None and apagado.solicitado:
        raise OperacionInterrumpida("Procesamiento detenido por apagado")


@contextmanager
def entorno_worker(configuracion, *, limpiar=None):
    """Abre las señales, el emisor de latidos y el transporte, y atiende el apagado"""
    from src.common.runtime.latidos import iniciar_latidos_desde_entorno
    from src.middleware.rabbitmq import MiddlewareRabbitMQ

    iniciado = False
    nombre_defecto = (
        f"{configuracion.proceso.grupo}"
        if configuracion.proceso.instancia == 0
        else f"{configuracion.proceso.grupo}-{configuracion.proceso.instancia}"
    )
    with Apagado() as apagado:
        if limpiar is not None:
            apagado.registrar_limpieza(limpiar)
        with iniciar_latidos_desde_entorno(nombre_defecto=nombre_defecto, apagado=apagado):
            try:
                with MiddlewareRabbitMQ(configuracion, apagado=apagado) as middleware:
                    iniciado = True
                    yield middleware, apagado
            except OperacionInterrumpida:
                if not iniciado or not apagado.solicitado:
                    raise
                REGISTRO.info("Worker detenido por solicitud de apagado")


class Worker(ABC):
    """Conecta los callbacks de negocio con el middleware que le pasa el proceso.

    El que lo crea es el que abre y cierra el middleware. Para frenarlo se llama a
    detener() (fuera del handler de la señal), asi el ciclo termina sin hacer polling
    """

    # grupos que reciben las notificaciones de rechazo de este worker. Se cierran al terminar la
    # ejecucion: el destino no la da por completa hasta recibir el EOF de todos sus productores
    destinos_errores = ()

    # valores por defecto de clase, para poder usar envio() sin pasar por __init__ (tests)
    _middleware = None
    _indice_salida = 0

    def __init__(self, middleware):
        self._middleware = middleware
        self._detenido = False
        self._completada = None
        self._apagado = None
        self._limpiezas = []
        self._cerrado = False
        self._clientes_vistos = set()
        self._indice_salida = 0
        self._entrada_finalizando = None
        self.registrar_limpieza(self._clientes_vistos.clear)

    def ejecutar(self, apagado=None):
        """Consume entradas y libera los recursos al terminar, fallar o recibir una señal"""
        self._apagado = apagado
        try:
            while not self._detenido and not self._cerrado:
                self.comprobar_detencion()
                self._completada = None
                self._middleware.recibir(self._procesar, al_finalizar=self._finalizar)
                if self._completada is not None:
                    self._middleware.liberar_ejecucion(self._completada)
        except BaseException:
            try:
                self.cerrar()
            except Exception:
                REGISTRO.exception("Falló la limpieza del worker; se conserva el error original")
            raise
        else:
            self.cerrar()

    def comprobar_detencion(self):
        """Corta el negocio en un punto seguro si pidieron apagar el proceso"""
        comprobar_apagado(self._apagado)

    def registrar_limpieza(self, operacion):
        """Registra una limpieza local (no publica resultados ni cierres)"""
        if self._cerrado:
            raise RuntimeError("El worker ya está cerrado")
        if not callable(operacion):
            raise TypeError("La limpieza debe ser invocable")
        self._limpiezas.append(operacion)

    def anunciar_cliente(self, nombre, id_ejecucion):
        """Loguea la primera vez que le llegan datos de una ejecucion a este worker"""
        if id_ejecucion not in self._clientes_vistos:
            self._clientes_vistos.add(id_ejecucion)
            REGISTRO.info("%s: llegó un nuevo cliente (ejecución '%s')", nombre, id_ejecucion)

    def cerrar(self):
        """Libera todos los recursos locales (una sola vez) sin mandar EOF"""
        if self._cerrado:
            return
        self._cerrado = self._detenido = True
        errores = []
        for operacion in self._limpiezas:
            try:
                operacion()
            except Exception as error:
                errores.append(error)
        self._limpiezas.clear()
        if errores:
            raise ExceptionGroup("Falló la limpieza del worker", errores)

    def id_lote_actual(self):
        """id_entrada del lote que se esta procesando"""
        entrega = getattr(self._middleware, 'entrega_actual', None)
        if entrega is None:
            raise RuntimeError('No hay un lote en procesamiento')
        return entrega.id_entrada

    def envio(self, grupo, datos, *, clave_afinidad=None, instancia=None):
        """Arma una salida con identidad deterministica: (id_entrada, indice).

        id_entrada es el del lote que se esta procesando (ver id_de_salidas) o, si estoy
        cerrando una entrada, sale de la ejecucion, la entrada y la replica productora.
        indice cuenta las salidas de ese id_entrada en el orden en que se arman, asi
        que reprocesar el mismo lote en el mismo orden da los mismos ids
        """
        entrega = getattr(self._middleware, 'entrega_actual', None)
        if entrega is not None:
            id_entrada = id_de_salidas(entrega)
        else:
            entrada = self._entrada_finalizando
            if entrada is None or datos.entrada.id_ejecucion != entrada.id_ejecucion:
                raise RuntimeError('El envío requiere una entrada activa de la misma ejecución')
            productor = self._middleware.identidad
            identidad = (productor.grupo, productor.instancia, entrada.id_ejecucion, entrada.nombre)
            id_entrada = str(uuid5(NAMESPACE_URL, 'finalizacion:' + repr(identidad)))
        indice = self._indice_salida
        self._indice_salida += 1
        return EnvioDatos.nuevo(
            grupo, datos, clave_afinidad,
            id_entrada=id_entrada, indice=indice, instancia=instancia,
        )

    def _procesar(self, datos):
        self.comprobar_detencion()
        self._indice_salida = 0
        self.procesar(datos)
        self.comprobar_detencion()

    def detener(self):
        """Frena las recepciones nuevas y deja terminar el callback que esta corriendo"""
        self._detenido = True
        self._middleware.detener_recepcion()

    def _finalizar(self, entrada):
        """Mantiene la misma identidad al ejecutar o retomar el cierre de una entrada"""
        self.comprobar_detencion()
        self._indice_salida = 0
        self._entrada_finalizando = entrada
        try:
            self.finalizar_entrada(entrada)
            self.comprobar_detencion()
        finally:
            self._entrada_finalizando = None
        if not self._middleware.entradas_pendientes(entrada.id_ejecucion):
            self._clientes_vistos.discard(entrada.id_ejecucion)
            for destino in self.destinos_errores:
                self._middleware.finalizar_entrada(destino, Entrada(entrada.id_ejecucion, ENTRADA_ERRORES))
            self._completada = entrada.id_ejecucion

    @abstractmethod
    def procesar(self, datos):
        """Procesa el lote y retorna con sus efectos recuperables y las salidas ya publicadas.

        Si el worker tiene estado, persiste el efecto y la identidad antes de retornar, asi
        si se reentrega reconoce el lote y no repite nada. Si no tiene estado, termina de
        publicar antes de retornar. Los errores se propagan, no se tragan
        """

    @abstractmethod
    def finalizar_entrada(self, entrada):
        """Recupera lo pendiente, completa publicaciones y cierres y persiste el fin del negocio.

        Tiene que poder repetirse despues de una caida y dar las mismas salidas. Solo
        retorna cuando sus efectos ya son recuperables
        """


def destinos_errores(configuracion):
    """Grupos a los que este proceso les manda las notificaciones de rechazo"""
    grupo = configuracion.proceso.grupo
    return tuple(sorted({
        ruta.destino for ruta in configuracion.rutas
        if ruta.origen == grupo and ruta.entrada == ENTRADA_ERRORES
    }))


class WorkerBase(Worker):
    """Abre el middleware con la configuracion y adapta los callbacks de los nodos"""

    def __init__(self, ruta_configuracion):
        from src.middleware.configuracion.cargador import cargar_configuracion

        self.configuracion = cargar_configuracion(ruta_configuracion)
        self.middleware = None
        super().__init__(self.middleware)
        self.destinos_errores = destinos_errores(self.configuracion)

    def iniciar(self):
        """Abre el transporte con el apagado comun y registra la limpieza del worker"""
        with entorno_worker(self.configuracion, limpiar=self.cerrar) as (middleware, apagado):
            self.middleware = self._middleware = middleware
            self.ejecutar(apagado)

    def finalizar_entrada(self, entrada):
        """Le delega la finalizacion de negocio al callback del nodo"""
        self.al_finalizar(entrada)

    @abstractmethod
    def al_finalizar(self, entrada):
        """Manda lo pendiente y cierra las salidas de la entrada"""
