# CDC MySQL-Debezium-Kafka

## Propósito del Proyecto

Sistema de **Change Data Capture (CDC)** que captura cambios en tiempo real de una base de datos MySQL transaccional y los replica en una base de datos MySQL de réplica utilizando Apache Kafka como intermediario y Apache Spark para el procesamiento de streams.

## Características

- **Captura de cambios en tiempo real** usando Debezium MySQL Connector
- **Procesamiento de streams** con Apache Spark Structured Streaming
- **Replicación automática** de datos entre bases de datos MySQL
- **Manejo de operaciones CRUD** (INSERT, UPDATE, DELETE)
- **Arquitectura distribuida** con Docker Compose

## Instrucciones de Despliegue

### Prerrequisitos
- Docker y Docker Compose instalados
- Python 3.8+
- Al menos 4GB de RAM disponible

### Pasos de Despliegue

1. **Clonar el repositorio y navegar al directorio**
   ```bash
   cd cdc-mysql-debezium-kafka
   ```

2. **Configurar variables de entorno**
   ```bash
   cp .env.example .env
   # Editar .env con las credenciales apropiadas
   ```

3. **Levantar la infraestructura**
   ```bash
   docker-compose up -d
   ```

4. **Instalar dependencias de Python**
   ```bash
   pip install -r requirements.txt
   ```

5. **Ejecutar los procesadores de CDC**
   ```bash
   # Opción 1: En terminales separadas
   python Movie.py
   python Person.py
   python Gender.py
   python Participant.py
   python Movie_Gender.py
   
   # Opción 2: En una sola terminal (background)
   python Movie.py & python Person.py & python Gender.py & python Participant.py & python Movie_Gender.py
   ```
## Estructura del Proyecto

```
cdc-mysql-debezium-kafka/
├── init-db/
│   ├── db_movies_netflix_transact.sql    # Schema base de datos origen
│   └── db_movies_netflix_replica.sql     # Schema base de datos réplica
├── .env                                  # Variables de entorno
├── .env.example                         # Plantilla de variables de entorno
├── .gitignore                           # Archivos ignorados por Git
├── docker-compose.yml                   # Configuración de servicios
├── register-mysql.json                 # Configuración Debezium connector
├── requirements.txt                     # Dependencias Python
├── Movie.py                            # Procesador CDC para tabla Movie
├── Person.py                           # Procesador CDC para tabla Person
├── Gender.py                           # Procesador CDC para tabla Gender
├── Participant.py                      # Procesador CDC para tabla Participant
├── Movie_Gender.py                     # Procesador CDC para tabla Movie_Gender
└── README.md                           # Documentación del proyecto
```

## Esquemas de las Bases de Datos

### Base de Datos: `db_movies_netflix_transact` (Origen)
```sql
-- Tabla de películas
CREATE TABLE Movie (
  movieID VARCHAR(8) PRIMARY KEY NOT NULL,
  movieTitle VARCHAR(100) NOT NULL,
  releaseDate DATE NOT NULL,
  originalLanguage VARCHAR(100) DEFAULT NULL,
  link VARCHAR(50) DEFAULT NULL
);

-- Tabla de personas
CREATE TABLE Person (
  personID VARCHAR(8) PRIMARY KEY NOT NULL,
  name VARCHAR(100) NOT NULL,
  birthday DATE NOT NULL
);

-- Tabla de géneros
CREATE TABLE Gender (
  genderId INTEGER PRIMARY KEY NOT NULL,
  name VARCHAR(100) NOT NULL
);

-- Tabla de participantes (actores, directores, etc.)
CREATE TABLE Participant (
  movieId VARCHAR(8) PRIMARY KEY NOT NULL,
  personId VARCHAR(8),
  participantRole VARCHAR(30),
  FOREIGN KEY (movieId) REFERENCES Movie (movieID),
  FOREIGN KEY (personId) REFERENCES Person (personId)
);

-- Tabla de relación película-género
CREATE TABLE Movie_Gender (
  movieId VARCHAR(8) PRIMARY KEY NOT NULL,
  genderId INTEGER,
  FOREIGN KEY (movieId) REFERENCES Movie (movieID),
  FOREIGN KEY (genderId) REFERENCES Gender (genderId)
);
```

### Base de Datos: `db_movies_netflix_replica` (Destino)
Misma estructura que la base de datos origen, sin el usuario `debezium`.

## Tecnologías Utilizadas

### Infraestructura y Orquestación
- **Docker & Docker Compose** - Containerización y orquestación
- **Apache Zookeeper** - Coordinación de servicios distribuidos

### Streaming y Mensajería
- **Apache Kafka 7.4.0** - Plataforma de streaming distribuida
- **Debezium 2.7.3** - Plataforma CDC para captura de cambios

### Procesamiento de Datos
- **Apache Spark 3.5.0** - Motor de procesamiento distribuido
- **PySpark** - API de Python para Spark
- **Spark Structured Streaming** - Procesamiento de streams en tiempo real

### Bases de Datos
- **MySQL 8.0** - Base de datos relacional (origen y réplica)
- **MySQL Connector/Python 9.4.0** - Driver para conexiones Python-MySQL

### Desarrollo
- **Python 3.8+** - Lenguaje de programación principal
- **python-dotenv 1.1.1** - Manejo de variables de entorno

## Notas Importantes

### Configuración de MySQL
- La base de datos origen debe tener habilitado el **binary logging** con formato ROW
- El usuario `debezium` requiere permisos específicos: `SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT`

### Arquitectura del Sistema
- **Patrón CDC**: Captura cambios sin impactar el rendimiento de la base origen
- **Procesamiento asíncrono**: Cada tabla tiene su propio procesador independiente
- **Idempotencia**: Las operaciones pueden ejecutarse múltiples veces sin efectos secundarios

### Monitoreo y Troubleshooting
- Los logs de cada procesador incluyen contadores de operaciones por batch
- Verificar conectividad entre servicios si hay fallos de conexión
- El conector Debezium se registra automáticamente al iniciar los servicios

### Escalabilidad
- Cada procesador puede ejecutarse en paralelo
- Kafka topics configurados con 1 partición (ajustable según carga)
- Spark workers configurables para mayor paralelismo

### Limitaciones Actuales
- Configurado para entorno de desarrollo (single-node)
- Sin autenticación/autorización en Kafka
- Réplica síncrona (no optimizada para alta latencia)