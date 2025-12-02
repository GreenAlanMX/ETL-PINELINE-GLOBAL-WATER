<<<<<<< HEAD
Configuración y Ejecución del Pipeline ETL de Airflow

Este archivo contiene los pasos para levantar el entorno de Apache Airflow usando Docker Compose y ejecutar el DAG de consumo global de agua (water_consumption_etl_dag.py).

1. Estructura de Carpetas

Asegúrate de que la siguiente estructura de carpetas exista en el mismo directorio donde guardaste docker-compose.yml:

.
├── dags/
│   └── water_consumption_etl_dag.py  <- TU CÓDIGO DAG
├── include/
│   └── water_consumption_raw.csv     <- TU ARCHIVO DE DATOS (Renombra el que subiste)
├── logs/
├── plugins/
├── pg_data/
└── docker-compose.yml


Punto CRÍTICO: Tu archivo de datos CSV (cleaned_global_water_consumption.csv que subiste) debe ser renombrado a water_consumption_raw.csv y colocado dentro de la carpeta include/ para que la tarea extract_data del DAG pueda encontrarlo, tal como está definido en RAW_CSV_PATH.

2. Inicialización de Airflow

Abre una terminal en el directorio raíz donde se encuentra docker-compose.yml.

Ejecuta el comando para inicializar la base de datos de Airflow y crear el usuario administrador:

docker-compose up airflow-init


Espera a que este comando termine. Puede tardar un par de minutos en migrar la BD y crear el usuario admin:admin.

3. Ejecución del Entorno

Una vez que la inicialización haya terminado, inicia los servicios principales (scheduler y webserver) en segundo plano:

docker-compose up -d


4. Visualización del DAG

Abre tu navegador web y navega a la interfaz de usuario de Airflow: http://localhost:8080

Ingresa con las credenciales:

Usuario: admin

Contraseña: admin

Busca tu DAG llamado global_water_consumption_etl.

Activa el DAG (cambiando el switch de apagado a encendido).

Haz clic en el botón "Play" (Trigger DAG) para iniciar la primera ejecución y observar cómo se ejecuta el flujo E-T-L y las tareas paralelas de transform_chunk.

¡Con esto tendrás tu ambiente Airflow listo para ver el flujo! Si tienes alguna duda durante la configuración, ¡solo pregunta!
=======
# ETL-PINELINE-GLOBAL-WATER
>>>>>>> d411ba1f1fc49c12fd73a6cc9734f763b67e783f
