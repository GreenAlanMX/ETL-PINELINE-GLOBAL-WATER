import pandas as pd
import os
import logging
from datetime import datetime
from airflow.decorators import dag, task

# Configuración básica para el manejo de logs (Error Handling)
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# --- Rutas de Archivos Simuladas (Ajustar según la configuración de tu entorno Airflow) ---
# En un entorno real, estos archivos estarían en un volumen compartido o en S3/GCS.
# Aquí asumimos que el CSV se encuentra en una carpeta 'include' del DAG.
RAW_CSV_PATH = 'ETL-PINELINE-GLOBAL-WATER\include\water_consumption_raw.csv'  # Nombre del archivo original
PROCESSED_PARQUET_PATH = 'ETL-PINELINE-GLOBAL-WATER\dags\data\processed'
CHUNK_SIZE = 10000  # Tamaño del chunk para lectura escalable (Scaling Consideration: Chunk processing)

# Definición del DAG
@dag(
    dag_id='global_water_consumption_etl',
    start_date=datetime(2023, 1, 1),
    schedule_interval='@daily', # Scheduling: Ejecución diaria
    catchup=False,
    tags=['etl', 'water_security'],
    default_args={
        'owner': 'airflow',
        'retries': 3,  # Error Handling: Reintentos en caso de fallo
        'retry_delay_sec': 5,
    }
)
def water_consumption_etl_pipeline():
    """
    Define el pipeline ETL para el análisis de consumo global de agua.
    Utiliza TaskFlow API para la orquestación.
    """

    # 1. Tarea de EXTRACT
    @task
    def extract_data(file_path: str, chunksize: int) -> list:
        """
        Simula la descarga y lee el dataset por chunks para eficiencia de memoria.
        (Scaling Consideration: Chunk processing)
        Retorna una lista de DataFrames, donde cada elemento es un chunk.
        """
        logger.info(f"Iniciando extracción y lectura de datos en chunks desde: {file_path}")
        
        # En un entorno real, aquí iría el código para descargar el archivo desde una fuente (S3, API, URL)
        # Ejemplo: requests.get(url).content.to_file(file_path)

        # Usamos try/except para el manejo de errores
        try:
            # Recreamos un archivo dummy con el nombre esperado para que pandas lo lea.
            # NOTA: En la práctica, el archivo 'cleaned_global_water_consumption.csv'
            # debería estar presente en el path especificado.
            # Para fines de demostración, asumimos que este paso ha ocurrido y el archivo 'water_consumption_raw.csv' existe.
            if not os.path.exists(file_path):
                # Usamos el archivo subido por el usuario como fuente para la simulación
                current_dir = os.path.dirname(os.path.abspath(__file__))
                # Ajusta el path para que el archivo subido sea considerado el RAW_CSV_PATH
                # Aquí se requiere que el usuario mueva el archivo subido al path esperado en su entorno Airflow.
                # Como no puedo manipular archivos externos, simulamos la lectura directa del path.
                logger.warning(f"Archivo no encontrado en {file_path}. Asegúrate de que tu archivo 'cleaned_global_water_consumption.csv' esté accesible aquí.")
                # Simulamos un error para probar 'retries' si el archivo no está
                # raise FileNotFoundError(f"Simulación: Archivo de datos no encontrado en {file_path}")
            
            chunks = []
            # pandas.read_csv con iterator=True y chunksize
            for i, chunk in enumerate(pd.read_csv(file_path, chunksize=chunksize)):
                chunks.append(chunk)
                logger.info(f"Chunk {i+1} cargado con {len(chunk)} filas.")
            
            if not chunks:
                 logger.error("El archivo CSV no contenía datos o estaba vacío.")
                 # Se puede agregar lógica de reintento/falla específica aquí
            
            return chunks
        except Exception as e:
            logger.error(f"Error en la extracción de datos: {e}") # Error Handling: Logging
            raise  # Re-lanza la excepción para que Airflow marque la tarea como fallida y use los reintentos
            
    # 2. Tarea de TRANSFORM (Mapeada dinámicamente)
    @task
    def transform_chunk(chunk_df: pd.DataFrame) -> pd.DataFrame:
        """
        Limpia, formatea y crea features en un chunk de datos.
        Esta tarea se ejecutará en paralelo para cada chunk (Scaling Consideration: Parallel tasks).
        """
        logger.info(f"Procesando chunk con {len(chunk_df)} filas.")
        
        # 2.1. Cleaning (Missing values, duplicates, type formatting)
        
        # Eliminar duplicados (si existieran dentro del chunk, aunque no es exhaustivo)
        chunk_df = chunk_df.drop_duplicates()

        # Normalizar nombres de columnas (limpieza de espacios, etc., si es necesario)
        chunk_df.columns = chunk_df.columns.str.strip().str.replace(' ', '_').str.replace('(', '').str.replace(')', '').str.replace('%', 'percent')
        
        # Identificar columnas numéricas para limpieza
        numeric_cols = [
            'Total_Water_Consumption_Billion_Cubic_Meters', 
            'Per_Capita_Water_Use_Liters_per_Day', 
            'Agricultural_Water_Use_percent', 
            'Industrial_Water_Use_percent',
            'Household_Water_Use_percent',
            'Rainfall_Impact_Annual_Precipitation_in_mm',
            'Groundwater_Depletion_Rate_percent'
        ]
        
        for col in numeric_cols:
            # Forzar tipo numérico, convirtiendo errores a NaN
            chunk_df[col] = pd.to_numeric(chunk_df[col], errors='coerce')
            
            # Manejo de valores faltantes (Missing values): imputación con la media del chunk
            if chunk_df[col].isnull().any():
                mean_val = chunk_df[col].mean()
                chunk_df[col].fillna(mean_val, inplace=True)
                logger.info(f"Columna {col}: {chunk_df[col].isnull().sum()} valores NaN imputados con la media ({mean_val:.2f})")
                
        # 2.2. Aggregation or Feature Creation
        
        # Feature Creation: Crear una columna para el uso de agua No-Agrícola
        chunk_df['Non_Agricultural_Water_Use_percent'] = (
            chunk_df['Industrial_Water_Use_percent'] + chunk_df['Household_Water_Use_percent']
        )
        
        # Estandarizar la columna 'Country'
        chunk_df['Country'] = chunk_df['Country'].astype(str).str.strip().str.upper()

        logger.info(f"Chunk transformado exitosamente. Columnas añadidas y limpieza completada.")
        return chunk_df
        
    # 3. Tarea de LOAD (Agregación Final y Almacenamiento)
    @task
    def aggregate_and_load(transformed_chunks: list, output_path: str):
        """
        Combina todos los chunks transformados, realiza la agregación final y guarda
        el resultado en un archivo Parquet (Scaling Consideration: Efficient data format).
        """
        logger.info("Iniciando la fase de agregación y carga (LOAD).")
        
        # Convertir la lista de DataFrames (chunks) en un solo DataFrame
        combined_df = pd.concat(transformed_chunks, ignore_index=True)
        logger.info(f"Total de filas combinadas: {len(combined_df)}")
        
        # Agregación Final: Calcular el consumo total promedio por país
        agg_data = combined_df.groupby('Country').agg(
            Average_Total_Consumption=('Total_Water_Consumption_Billion_Cubic_Meters', 'mean'),
            Average_Per_Capita_Use=('Per_Capita_Water_Use_Liters_per_Day', 'mean'),
            Max_Groundwater_Depletion=('Groundwater_Depletion_Rate_percent', 'max'),
            Avg_Non_Agricultural_Use=('Non_Agricultural_Water_Use_percent', 'mean'),
            Count=('Year', 'count')
        ).reset_index()
        
        agg_data = agg_data.rename(columns={'Count': 'Num_Years_Observed'})
        logger.info(f"Datos agregados por país. Se generaron {len(agg_data)} filas de resumen.")

        # 3.1. Load: Store the cleaned dataset into a local folder (as Parquet)
        
        # Asegurar que el directorio de salida existe
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        
        # Guardar en formato Parquet (Efficient data format)
        agg_data.to_parquet(output_path, index=False)
        logger.info(f"Datos finales guardados exitosamente en Parquet en: {output_path}")

        # Opcional: También guardar como CSV (Convert to a cleaned CSV)
        csv_output_path = output_path.replace('.parquet', '.csv')
        agg_data.to_csv(csv_output_path, index=False)
        logger.info(f"Copia de seguridad en CSV guardada en: {csv_output_path}")
        
        return output_path

    # Definición del flujo del DAG
    
    # 1. Extraer los datos en chunks
    water_chunks = extract_data(file_path="ETL-PINELINE-GLOBAL-WATER\include\cleaned_global_water_consumption.csv", chunksize=CHUNK_SIZE)
    
    # 2. Transformar cada chunk en paralelo (Scaling Consideration: Parallel tasks)
    transformed_chunks = transform_chunk.expand(chunk_df=water_chunks)
    
    # 3. Combinar los resultados transformados, agregar y cargar el resultado final
    final_output_path = aggregate_and_load(transformed_chunks, output_path="ETL-PINELINE-GLOBAL-WATER\logs\pg_data")

# Instanciar el DAG
water_consumption_dag = water_consumption_etl_pipeline()