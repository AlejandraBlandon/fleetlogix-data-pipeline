# 🚚 FleetLogix – Pipeline de datos de punta a punta

Proyecto integrador del **Módulo 2** del bootcamp de Data Science de **Henry**.

**FleetLogix** es una empresa ficticia de transporte y logística con **200 vehículos** que hace entregas de última milla en **5 ciudades de Colombia** (Bogotá, Medellín, Cali, Barranquilla y Cartagena). La empresa trabajaba con hojas de cálculo y necesitaba modernizar su infraestructura de datos.

En este proyecto construí el camino completo de los datos: desde una base de datos operativa en PostgreSQL hasta un Data Warehouse en Snowflake y el diseño de una arquitectura en la nube con AWS.

---

## 🛠️ Herramientas

**SQL · PostgreSQL · DBeaver · Python (Pandas, NumPy, Faker, psycopg2) · Snowflake · AWS (S3, Lambda, API Gateway, RDS, DynamoDB) · VS Code**

---

## 📌 Etapas del proyecto

### 1️⃣ Generación de datos sintéticos (`01_generacion_datos`)
- Analicé el modelo relacional de **6 tablas** (vehículos, conductores, rutas, viajes, entregas y mantenimiento) y documenté sus relaciones y restricciones.
- Completé el script de Python que genera datos realistas respetando el orden de las claves foráneas.
- **Resultado:** más de **505.000 registros** cargados en PostgreSQL (100.000 viajes y 400.001 entregas).

![Diagrama entidad-relación](images/diagrama_er.png)

### 2️⃣ Análisis SQL y optimización (`02_analisis_sql`)
- Ejecuté y documenté **12 consultas SQL** que responden preguntas de negocio: demanda por ciudad, productividad de conductores, rutas con mayor consumo de combustible, retrasos por día de la semana, entre otras.
- Usé **JOINs, CTEs y Window Functions** (RANK, LAG, LEAD, promedio móvil) y un pivot con CASE WHEN.
- Corregí un error en el GROUP BY de una consulta que calculaba mal el promedio por ruta.
- Analicé los planes de ejecución con **EXPLAIN ANALYZE** y creé **5 índices**.
- **Resultado:** la consulta más lenta (costo de mantenimiento por km) pasó de casi **8 segundos a 2 segundos**, una mejora del **74 %**.

### 3️⃣ Data Warehouse y pipeline ETL (`03_data_warehouse_etl`)
- Diseñé en **Snowflake** un **modelo estrella** (metodología Kimball) con una tabla de hechos de entregas y 6 dimensiones (fecha, hora, vehículo, conductor, ruta y cliente).
- Completé un **pipeline ETL en Python** que:
  - **Extrae** los datos de PostgreSQL.
  - **Transforma** y calcula métricas nuevas: tiempo de entrega, minutos de retraso, puntualidad, eficiencia de combustible (km/litro), costo e ingreso estimado por entrega. También limpia registros con valores imposibles.
  - **Carga** los datos en Snowflake sin duplicados (patrón *upsert*).
- Corregí dos errores del código original para que la carga funcionara con Snowflake.

### 4️⃣ Arquitectura en la nube con AWS (`04_arquitectura_aws`)
- Analicé y documenté una arquitectura para llevar FleetLogix a la nube:
  - **API Gateway** recibe los datos de la app de los conductores.
  - **3 funciones Lambda:** verificar entregas, calcular el tiempo estimado de llegada (ETA) y alertar desvíos de ruta.
  - **S3** guarda el histórico (y mueve a Glacier los datos de más de 90 días para ahorrar costos).
  - **RDS** para la base PostgreSQL en la nube y **DynamoDB** para el estado de las entregas en tiempo real.

![Arquitectura AWS](images/aws_architecture.png)

---

## 📂 Estructura del repositorio

```
fleetlogix-data-pipeline/
├── 01_generacion_datos/     # Esquema de la base y script de datos sintéticos
├── 02_analisis_sql/         # 12 consultas, EXPLAIN ANALYZE e índices
├── 03_data_warehouse_etl/   # Modelo estrella en Snowflake y pipeline ETL
├── 04_arquitectura_aws/     # Configuración AWS y funciones Lambda
├── docs/                    # Documentación detallada de cada etapa (PDF)
└── images/                  # Diagramas
```

## ▶️ Cómo ejecutarlo

1. Crear la base `fleetlogix` en PostgreSQL y ejecutar `01_generacion_datos/fleetlogix_db_schema.sql`.
2. Crear un archivo `.env` con las credenciales (`PG_HOST`, `PG_DATABASE`, `PG_USER`, `PG_PASSWORD`, `PG_PORT` y las de Snowflake `SF_...`). **Este archivo no se sube al repositorio.**
3. Ejecutar `python 01_generacion_datos/data_generation.py` para generar los datos.
4. Ejecutar las consultas de `02_analisis_sql` en DBeaver.
5. Ejecutar `03_data_warehouse_etl/dimensional_model.sql` en Snowflake y luego `python 03_data_warehouse_etl/etl_pipeline.py`.

> Nota: la estructura base de los scripts fue entregada por Henry. Mi trabajo fue completar las partes pendientes, corregir errores, ejecutar cada etapa y documentar los resultados.

---

## 👩‍💻 Autora

**Alejandra Blandón** – Data Analyst Junior
[LinkedIn](https://www.linkedin.com/in/alejandra-blandon-analyst/) · [GitHub](https://github.com/AlejandraBlandon)
