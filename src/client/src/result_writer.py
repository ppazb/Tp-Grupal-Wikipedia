import csv
import dataclasses
import logging
import os
import shutil

from ...common.protocol.registros import Esquema

LOG = logging.getLogger(__name__)

DIRECTORIO_IMAGENES = "imagenes"
PREFIJO_RESULTADOS = "resultados_finales_"


def _nombre_consulta(nombre_entrada):
    """Q1 llega por 'resultados_finales_q1', Q2 por 'resultados_finales_q2', etc."""
    return os.path.basename(nombre_entrada.removeprefix(PREFIJO_RESULTADOS))


class _Transferencia:
    """Imagen que se esta armando: cada fragmento se escribe en su desplazamiento, 
    llegue en el orden que llegue"""

    def __init__(self, ruta, total_bytes):
        self.ruta = ruta
        self.total_bytes = total_bytes
        self.archivo = open(ruta, "wb")
        self.desplazamientos = set()  # una reentrega no tiene que contarse dos veces
        self.recibidos = 0

    @property
    def completa(self):
        return self.recibidos >= self.total_bytes


class EscritorResultados:
    """
    Guarda en un directorio los resultados que llegan por lotes.

    Cada consulta tiene su archivo (q1.csv, q2.csv, q4.csv, q5.csv) con una fila por registro
    y encabezado, y los rechazos van a errores.csv.  
    Al crearse borra los CSV y las imagenes que dejo una ejecucion anterior.
    
    Especificos de q2: Las imagenes de Q2 se arman en
    imagenes/<id_transferencia>.img y se agregan a q2.csv cuando estan completas.
    Un articulo sin imagen queda con la columna archivo vacia.
    """

    def __init__(self, directorio, comprobar_detencion=None):
        self._comprobar_detencion = comprobar_detencion
        self._directorio = directorio
        self._tablas = {}
        self._transferencias = {}
        self._limpiar_resultados_previos()
        os.makedirs(os.path.join(directorio, DIRECTORIO_IMAGENES), exist_ok=True)

    def _limpiar_resultados_previos(self):
        """Una ejecucion no se tiene que mezclar con los archivos de la anterior, asi que borra imagenes y CSV"""
        shutil.rmtree(os.path.join(self._directorio, DIRECTORIO_IMAGENES), ignore_errors=True)
        if os.path.isdir(self._directorio):
            for nombre in os.listdir(self._directorio):
                if nombre.endswith(".csv"):
                    os.remove(os.path.join(self._directorio, nombre))

    def escribir(self, nombre_entrada, lote):
        if lote.esquema is Esquema.FRAGMENTO_IMAGEN:
            for fragmento in lote.registros:
                if self._comprobar_detencion is not None:
                    self._comprobar_detencion()
                self._escribir_fragmento(nombre_entrada, fragmento)
            return
        for registro in lote.registros:
            if self._comprobar_detencion is not None:
                self._comprobar_detencion()
            self._fila(nombre_entrada, dataclasses.astuple(registro), [c.name for c in dataclasses.fields(registro)])

    def _fila(self, nombre_entrada, valores, columnas):
        tabla = self._tablas.get(nombre_entrada)
        if tabla is None:
            archivo = open(
                os.path.join(self._directorio, f"{_nombre_consulta(nombre_entrada)}.csv"),
                "w", encoding="utf-8", newline="",
            )
            tabla = self._tablas[nombre_entrada] = (archivo, csv.writer(archivo))
            tabla[1].writerow(columnas)
        tabla[1].writerow(valores)

    def _escribir_fragmento(self, nombre_entrada, fragmento):
        transferencia = self._transferencias.get(fragmento.id_transferencia)
        if transferencia is None and fragmento.total_bytes == 0:
            # Artículo sin imagen: figura en la respuesta con la columna de archivo vacía
            self._fila(nombre_entrada, (fragmento.nombre, fragmento.url, ""), ("nombre", "url", "archivo"))
            return
        if transferencia is None:
            ruta = os.path.join(self._directorio, DIRECTORIO_IMAGENES, f"{fragmento.id_transferencia}.img")
            transferencia = self._transferencias[fragmento.id_transferencia] = _Transferencia(ruta, fragmento.total_bytes)
        if fragmento.desplazamiento not in transferencia.desplazamientos:
            transferencia.desplazamientos.add(fragmento.desplazamiento)
            transferencia.archivo.seek(fragmento.desplazamiento)
            if transferencia.archivo.write(fragmento.fragmento) != len(fragmento.fragmento):
                raise OSError("Escritura incompleta del fragmento de imagen")
            transferencia.recibidos += len(fragmento.fragmento)
        if transferencia.completa:
            transferencia.archivo.close()
            del self._transferencias[fragmento.id_transferencia]
            # Ruta relativa a la carpeta del cliente: la absoluta es la del contenedor y no sirve en el host
            relativa = os.path.relpath(transferencia.ruta, self._directorio)
            self._fila(nombre_entrada, (fragmento.nombre, fragmento.url, relativa), ("nombre", "url", "archivo"))

    def sincronizar(self):
        """Vuelca a disco lo escrito hasta ahora: el cliente lo confirma recién después de esto."""
        for archivo, _ in self._tablas.values():
            archivo.flush()
        for transferencia in self._transferencias.values():
            transferencia.archivo.flush()

    def cerrar(self):
        """Cierra todos los archivos y elimina imágenes incompletas, una sola vez."""
        tablas, self._tablas = self._tablas, {}
        transferencias, self._transferencias = self._transferencias, {}
        errores = []
        for archivo, _ in tablas.values():
            try:
                archivo.close()
            except OSError as error:
                errores.append(error)
        for transferencia in transferencias.values():
            try:
                transferencia.archivo.close()
            except OSError as error:
                errores.append(error)
            try:
                os.remove(transferencia.ruta)
            except FileNotFoundError:
                pass
            except OSError as error:
                errores.append(error)
        if errores:
            raise ExceptionGroup("No se pudieron liberar todos los resultados", errores)
