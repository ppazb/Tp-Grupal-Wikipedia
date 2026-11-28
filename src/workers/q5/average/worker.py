import logging
from typing import Dict

from src.middleware.interfaz import OperacionInterrumpida
from src.workers.base_worker import WorkerBase
from src.workers.deduplicacion import DedupPorOrigen
from src.workers.registro_wal import codificar, decodificar, entrega_de
from src.workers.wal_ejecuciones import WalsPorEjecucion
from src.common.protocol.dto import Datos, Entrada
from src.common.protocol.primitivas import BYTES_U8, BYTES_U64, EscritorBinario, LectorBinario
from src.common.protocol.registros import Esquema, Lote, CantidadPalabras, ResumenHistorico

logger = logging.getLogger(__name__)

ENTRADA = "cantidades_historicas"
TIPO_LOTE = 1  # registro del WAL: identidad del lote + suma + cantidad de artículos
TIPO_FOTO = 2  # registro del WAL: suma + artículos + ventanas de deduplicación
REGISTROS_POR_FOTO = 10_000  # cada tantos lotes el WAL se reemplaza por una foto
MAX_BYTES_FOTO = 1 << 28


class AverageQ5Worker(WorkerBase):
    """Calcula la suma y cantidad de artículos históricos (<= 2020) para determinar el promedio.

    Cada lote procesado se agrega al WAL de su ejecución y cada REGISTROS_POR_FOTO lotes el
    WAL se reemplaza por una foto (suma, artículos y ventanas de deduplicación). Al arrancar,
    el estado se reconstruye desde la foto y los lotes posteriores.
    """

    def __init__(self, ruta_configuracion: str, directorio_wal: str = None):
        super().__init__(ruta_configuracion)
        # Diccionario aislado por ejecución para soporte multi-client concurrente
        self._acumuladores: Dict[str, Dict[str, int]] = {}
        self._desde_foto: Dict[str, int] = {}  # lotes escritos desde la última foto, por ejecución
        self.registrar_limpieza(self._acumuladores.clear)
        self._dedup = DedupPorOrigen(self.configuracion.limites.ventana_lotes)
        self._wals = WalsPorEjecucion(directorio_wal)
        self.registrar_limpieza(self._wals.cerrar)
        self._recuperar()

    def _recuperar(self) -> None:
        for id_ejecucion, registros in self._wals.recuperar():
            for datos in registros:
                if LectorBinario(datos).entero(BYTES_U8) == TIPO_FOTO:
                    lector = LectorBinario(datos)
                    lector.entero(BYTES_U8)
                    suma, articulos = lector.entero(BYTES_U64), lector.entero(BYTES_U64)
                    blob = lector.bloque()
                    lector.finalizar()
                    self._acumuladores[id_ejecucion] = {"suma": suma, "articulos": articulos}
                    self._dedup.restaurar(id_ejecucion, blob)
                    self._desde_foto[id_ejecucion] = 0
                    continue
                _, identidad, lector = decodificar(datos)
                suma, articulos = lector.entero(BYTES_U64), lector.entero(BYTES_U64)
                lector.finalizar()
                self._sumar(id_ejecucion, suma, articulos)
                self._dedup.registrar(entrega_de(Entrada(id_ejecucion, ENTRADA), identidad))
                self._desde_foto[id_ejecucion] = self._desde_foto.get(id_ejecucion, 0) + 1

    def _sumar(self, id_ejecucion: str, suma: int, articulos: int) -> None:
        totales = self._acumuladores.setdefault(id_ejecucion, {"suma": 0, "articulos": 0})
        totales["suma"] += suma
        totales["articulos"] += articulos

    def _foto(self, id_ejecucion: str) -> bytes:
        totales = self._acumuladores[id_ejecucion]
        escritor = EscritorBinario(MAX_BYTES_FOTO)
        escritor.entero(TIPO_FOTO, BYTES_U8)
        escritor.entero(totales["suma"], BYTES_U64)
        escritor.entero(totales["articulos"], BYTES_U64)
        escritor.binario(self._dedup.serializar(id_ejecucion))
        return escritor.resultado()

    def procesar(self, datos: Datos) -> None:
        id_ejecucion = datos.entrada.id_ejecucion
        self.anunciar_cliente("q5_average", id_ejecucion)
        entrega = self.middleware.entrega_actual
        if self._wals.esta_cerrada(id_ejecucion) or self._dedup.es_duplicado(entrega):
            return

        subtotal_palabras = 0
        articulos_lote = 0
        for registro in datos.contenido.registros:
            self.comprobar_detencion()
            if isinstance(registro, CantidadPalabras):
                subtotal_palabras += registro.cantidad
                articulos_lote += 1

        # Este worker no publica por lote: solo persiste y después actualiza la memoria
        self._wals.agregar(id_ejecucion, codificar(TIPO_LOTE, entrega, lambda escritor: (
            escritor.entero(subtotal_palabras, BYTES_U64), escritor.entero(articulos_lote, BYTES_U64),
        )))
        self._sumar(id_ejecucion, subtotal_palabras, articulos_lote)
        self._dedup.registrar(entrega)
        self._desde_foto[id_ejecucion] = self._desde_foto.get(id_ejecucion, 0) + 1
        if self._desde_foto[id_ejecucion] >= REGISTROS_POR_FOTO:
            self._wals.reemplazar(id_ejecucion, [self._foto(id_ejecucion)])
            self._desde_foto[id_ejecucion] = 0

        logger.debug(
            "q5_average: lote de %d artículos para '%s'. Acumulado: %d palabras en %d artículos",
            articulos_lote, id_ejecucion,
            self._acumuladores[id_ejecucion]["suma"],
            self._acumuladores[id_ejecucion]["articulos"]
        )

    def al_finalizar(self, entrada: Entrada) -> None:
        """Al recibir EOF consolidado de históricos, emite el resumen a q5_comparator y cierra la ejecución."""
        id_ejecucion = entrada.id_ejecucion
        if self._wals.esta_cerrada(id_ejecucion):
            return

        totales = self._acumuladores.get(id_ejecucion, {"suma": 0, "articulos": 0})
        resumen = ResumenHistorico(suma=totales["suma"], articulos=totales["articulos"])
        entrada_resumen = Entrada(id_ejecucion, "resumen_historico")
        lote_resumen = Lote(Esquema.RESUMEN_HISTORICO, (resumen,))

        try:
            self.middleware.publicar(self.envio(
                "q5_comparator", Datos(entrada_resumen, lote_resumen), clave_afinidad=id_ejecucion,
            ))
            self.middleware.finalizar_entrada("q5_comparator", entrada_resumen)
        except OperacionInterrumpida:
            raise
        except Exception as error:
            logger.error("q5_average: error al publicar resumen a q5_comparator: %s", error)
            raise

        self._wals.cerrar_ejecucion(id_ejecucion)
        self._acumuladores.pop(id_ejecucion, None)
        self._desde_foto.pop(id_ejecucion, None)
        self._dedup.cerrar_ejecucion(id_ejecucion)
