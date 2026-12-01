"""
FleetLogix - Pipeline ETL Automático
Extrae de PostgreSQL, Transforma y Carga en Snowflake
Ejecución diaria automatizada
"""

import psycopg2
import snowflake.connector
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import logging
import schedule
import time
import json
import warnings
from typing import Dict, List, Tuple
import os
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    # python-dotenv not installed or .env missing; fall back to environment
    pass

# Configuración de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_pipeline.log'),
        logging.StreamHandler()
    ]
)

# Configuración de conexiones (credenciales provistas desde variables de entorno)
# Rellena un archivo .env con las variables: PG_HOST, PG_DATABASE, PG_USER, PG_PASSWORD, PG_PORT
# y SF_ACCOUNT, SF_USER, SF_PASSWORD, SF_ROLE, SF_WAREHOUSE, SF_DATABASE, SF_SCHEMA
POSTGRES_CONFIG = {
    'host': os.getenv('PG_HOST', 'localhost'),
    'database': os.getenv('PG_DATABASE', 'fleetlogix'),
    'user': os.getenv('PG_USER', ''),
    'password': os.getenv('PG_PASSWORD', ''),
    'port': int(os.getenv('PG_PORT', 5432))
}

SNOWFLAKE_CONFIG = {
    'account': os.getenv('SF_ACCOUNT', ''),
    'user': os.getenv('SF_USER', ''),
    'password': os.getenv('SF_PASSWORD', ''),
    'role': os.getenv('SF_ROLE', ''),
    'warehouse': os.getenv('SF_WAREHOUSE', ''),
    'database': os.getenv('SF_DATABASE', ''),
    'schema': os.getenv('SF_SCHEMA', '')
}

class FleetLogixETL:
    def __init__(self):
        self.pg_conn = None
        self.sf_conn = None
        self.batch_id = int(datetime.now().timestamp())
        self.metrics = {
            'records_extracted': 0,
            'records_transformed': 0,
            'records_loaded': 0,
            'errors': 0
        }
    
    def connect_databases(self):
        """Establecer conexiones con PostgreSQL y Snowflake"""
        try:
            # PostgreSQL
            self.pg_conn = psycopg2.connect(**POSTGRES_CONFIG)
            logging.info(" Conectado a PostgreSQL")
            
            # Snowflake
            self.sf_conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
            cursor = self.sf_conn.cursor()
            if SNOWFLAKE_CONFIG.get('database'):
                cursor.execute(f"USE DATABASE {SNOWFLAKE_CONFIG['database']}")
            schema = SNOWFLAKE_CONFIG.get('schema')
            if schema and schema != '<none selected>':
                cursor.execute(f"USE SCHEMA {schema}")
            else:
                logging.warning("Snowflake schema no definido. Actualiza SNOWFLAKE_CONFIG['schema'] con el schema correcto.")
            logging.info(" Conectado a Snowflake")
            
            return True
        except Exception as e:
            logging.error(f" Error en conexión: {e}")
            return False
    
    def extract_daily_data(self) -> pd.DataFrame:
        """Extraer datos del día anterior de PostgreSQL"""
        logging.info(" Iniciando extracción de datos...")

        #TO DO#
        query = """
        SELECT 
            d.delivery_id,
            d.trip_id,
            d.tracking_number,
            d.customer_name,
            d.package_weight_kg,
            d.scheduled_datetime,
            d.delivered_datetime,
            d.delivery_status,
            d.recipient_signature,
            t.vehicle_id,
            t.driver_id,
            t.route_id,
            t.departure_datetime,
            t.arrival_datetime,
            t.fuel_consumed_liters,
            v.license_plate,
            v.vehicle_type,
            v.capacity_kg AS vehicle_capacity_kg,
            v.fuel_type,
            v.acquisition_date,
            v.status AS vehicle_status,
            drv.employee_code,
            drv.first_name,
            drv.last_name,
            drv.license_number,
            drv.license_expiry,
            drv.phone AS driver_phone,
            drv.hire_date,
            drv.status AS driver_status,
            r.distance_km,
            r.toll_cost,
            r.route_code,
            r.origin_city,
            r.destination_city,
            r.estimated_duration_hours
        FROM deliveries AS d
        INNER JOIN trips AS t
            ON d.trip_id = t.trip_id
        INNER JOIN routes AS r
            ON t.route_id = r.route_id
        INNER JOIN vehicles AS v
            ON t.vehicle_id = v.vehicle_id
        INNER JOIN drivers AS drv
            ON t.driver_id = drv.driver_id
        WHERE d.scheduled_datetime >= (
            SELECT MAX(scheduled_datetime) - INTERVAL '1 day'
            FROM deliveries
        )
        """
        
        try:
            with warnings.catch_warnings():
                warnings.simplefilter('ignore', UserWarning)
                df = pd.read_sql_query(query, self.pg_conn)
            self.metrics['records_extracted'] = len(df)
            logging.info(f" Extraídos {len(df)} registros")
            return df
        except Exception as e:
            logging.error(f" Error en extracción: {e}")
            self.metrics['errors'] += 1
            return pd.DataFrame()
    
    def transform_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """Transformar datos para el modelo dimensional"""
        logging.info(" Iniciando transformación de datos...")
        
        try:
            # Calcular métricas
            df['delivery_time_minutes'] = (
                (pd.to_datetime(df['delivered_datetime']) - 
                 pd.to_datetime(df['scheduled_datetime'])).dt.total_seconds() / 60
            ).round(2)
            
            df['delay_minutes'] = df['delivery_time_minutes'].apply(
                lambda x: max(0, x) if x > 0 else 0
            )
            
            df['is_on_time'] = df['delay_minutes'] <= 30
            
            # Calcular entregas por hora
            df['trip_duration_hours'] = (
                (pd.to_datetime(df['arrival_datetime']) - 
                 pd.to_datetime(df['departure_datetime'])).dt.total_seconds() / 3600
            ).round(2)
            
            # Agrupar entregas por trip para calcular entregas/hora
            deliveries_per_trip = df.groupby('trip_id').size()
            df['deliveries_in_trip'] = df['trip_id'].map(deliveries_per_trip)
            df['deliveries_per_hour'] = (
                df['deliveries_in_trip'] / df['trip_duration_hours']
            ).round(2)
            
            # Eficiencia de combustible
            df['fuel_efficiency_km_per_liter'] = (
                df['distance_km'] / df['fuel_consumed_liters']
            ).round(2)
            
            # Costo estimado por entrega
            df['cost_per_delivery'] = (
                (df['fuel_consumed_liters'] * 5000 + df['toll_cost']) / 
                df['deliveries_in_trip']
            ).round(2)
            
            # Revenue estimado (ejemplo: $20,000 base + $500 por kg)
            df['revenue_per_delivery'] = (20000 + df['package_weight_kg'] * 500).round(2)
            
            # Validaciones de calidad
            # No permitir tiempos negativos
            df = df[df['delivery_time_minutes'] >= 0]
            
            # No permitir pesos fuera de rango
            df = df[(df['package_weight_kg'] > 0) & (df['package_weight_kg'] < 10000)]
            
            # Manejar cambios históricos (SCD Type 2 para conductor/vehículo)
            df['valid_from'] = pd.to_datetime(df['scheduled_datetime']).dt.date
            df['valid_to'] = pd.to_datetime('9999-12-31')
            df['is_current'] = True
            
            self.metrics['records_transformed'] = len(df)
            logging.info(f" Transformados {len(df)} registros")
            
            return df
            
        except Exception as e:
            logging.error(f" Error en transformación: {e}")
            self.metrics['errors'] += 1
            return pd.DataFrame()
    
    def load_dimensions(self, df: pd.DataFrame):
        """Cargar o actualizar dimensiones en Snowflake"""
        logging.info(" Cargando dimensiones...")
        
        cursor = self.sf_conn.cursor()
        
        try:
            # Cargar dim_date
            date_values = pd.to_datetime(
                pd.concat([df['scheduled_datetime'], df['delivered_datetime']])
            ).dt.normalize().drop_duplicates().sort_values()
            date_rows = []
            for date_value in date_values:
                date_key = int(date_value.strftime('%Y%m%d'))
                quarter = (date_value.month - 1) // 3 + 1
                date_rows.append((
                    date_key,
                    date_value.date(),
                    int(date_value.dayofweek + 1),
                    date_value.strftime('%A'),
                    int(date_value.day),
                    int(date_value.dayofyear),
                    int(date_value.isocalendar().week),
                    int(date_value.month),
                    date_value.strftime('%B'),
                    quarter,
                    int(date_value.year),
                    bool(date_value.weekday() >= 5),
                    False,
                    '',
                    quarter,
                    int(date_value.year)
                ))
            if date_rows:
                for row in date_rows:
                    cursor.execute("""
                        UPDATE dim_date
                        SET full_date = %s,
                            day_of_week = %s,
                            day_name = %s,
                            day_of_month = %s,
                            day_of_year = %s,
                            week_of_year = %s,
                            month_num = %s,
                            month_name = %s,
                            quarter = %s,
                            year = %s,
                            is_weekend = %s,
                            is_holiday = %s,
                            holiday_name = %s,
                            fiscal_quarter = %s,
                            fiscal_year = %s
                        WHERE date_key = %s
                    """, (
                        row[1], row[2], row[3], row[4], row[5], row[6], row[7],
                        row[8], row[9], row[10], row[11], row[12], row[13], row[14], row[15], row[0]
                    ))
                    if cursor.rowcount == 0:
                        cursor.execute("""
                            INSERT INTO dim_date (
                                date_key, full_date, day_of_week, day_name,
                                day_of_month, day_of_year, week_of_year, month_num,
                                month_name, quarter, year, is_weekend,
                                is_holiday, holiday_name, fiscal_quarter, fiscal_year
                            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """, row)

            # Cargar dim_time
            time_values = pd.to_datetime(
                pd.concat([df['scheduled_datetime'], df['delivered_datetime']])
            ).dt.floor('min').drop_duplicates().sort_values()
            time_rows = []
            for time_value in time_values:
                hour = int(time_value.hour)
                minute = int(time_value.minute)
                second = int(time_value.second)
                time_key = hour * 100 + minute
                if hour < 6:
                    time_of_day = 'Madrugada'
                elif hour < 12:
                    time_of_day = 'Mañana'
                elif hour < 18:
                    time_of_day = 'Tarde'
                else:
                    time_of_day = 'Noche'
                if 6 <= hour < 14:
                    shift = 'Turno 1'
                elif 14 <= hour < 22:
                    shift = 'Turno 2'
                else:
                    shift = 'Turno 3'
                time_rows.append((
                    time_key,
                    hour,
                    minute,
                    second,
                    time_of_day,
                    time_value.strftime('%H:%M'),
                    time_value.strftime('%I:%M %p'),
                    time_value.strftime('%p'),
                    8 <= hour < 18,
                    shift
                ))
            if time_rows:
                for row in time_rows:
                    cursor.execute("""
                        UPDATE dim_time
                        SET hour = %s,
                            minute = %s,
                            second = %s,
                            time_of_day = %s,
                            hour_24 = %s,
                            hour_12 = %s,
                            am_pm = %s,
                            is_business_hour = %s,
                            shift = %s
                        WHERE time_key = %s
                    """, (
                        row[1], row[2], row[3], row[4], row[5], row[6], row[7], row[8], row[9], row[0]
                    ))
                    if cursor.rowcount == 0:
                        cursor.execute("""
                            INSERT INTO dim_time (
                                time_key, hour, minute, second, time_of_day,
                                hour_24, hour_12, am_pm, is_business_hour, shift
                            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """, row)

            # Cargar dim_vehicle
            vehicle_records = df[[
                'vehicle_id',
                'license_plate',
                'vehicle_type',
                'vehicle_capacity_kg',
                'fuel_type',
                'acquisition_date',
                'vehicle_status',
                'scheduled_datetime'
            ]].drop_duplicates(subset=['vehicle_id'])
            for _, row in vehicle_records.iterrows():
                vehicle_key = int(row['vehicle_id'])
                acquisition_date = pd.to_datetime(row['acquisition_date'], errors='coerce')
                scheduled_date = pd.to_datetime(row['scheduled_datetime'], errors='coerce')
                age_months = None
                if not pd.isna(acquisition_date) and not pd.isna(scheduled_date):
                    age_months = max(0,
                        (scheduled_date.year - acquisition_date.year) * 12 +
                        (scheduled_date.month - acquisition_date.month)
                    )
                cursor.execute("""
                    UPDATE dim_vehicle
                    SET vehicle_id = %s,
                        license_plate = %s,
                        vehicle_type = %s,
                        capacity_kg = %s,
                        fuel_type = %s,
                        acquisition_date = %s,
                        age_months = %s,
                        status = %s,
                        last_maintenance_date = %s,
                        valid_from = %s,
                        valid_to = %s,
                        is_current = %s
                    WHERE vehicle_key = %s
                """, (
                    row['vehicle_id'],
                    row['license_plate'],
                    row['vehicle_type'],
                    row['vehicle_capacity_kg'],
                    row['fuel_type'],
                    row['acquisition_date'],
                    age_months,
                    row['vehicle_status'],
                    None,
                    scheduled_date.date() if not pd.isna(scheduled_date) else None,
                    datetime(9999, 12, 31).date(),
                    True,
                    vehicle_key
                ))
                if cursor.rowcount == 0:
                    cursor.execute("""
                        INSERT INTO dim_vehicle (
                            vehicle_key, vehicle_id, license_plate, vehicle_type,
                            capacity_kg, fuel_type, acquisition_date, age_months,
                            status, last_maintenance_date, valid_from,
                            valid_to, is_current
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, (
                        vehicle_key,
                        row['vehicle_id'],
                        row['license_plate'],
                        row['vehicle_type'],
                        row['vehicle_capacity_kg'],
                        row['fuel_type'],
                        row['acquisition_date'],
                        age_months,
                        row['vehicle_status'],
                        None,
                        scheduled_date.date() if not pd.isna(scheduled_date) else None,
                        datetime(9999, 12, 31).date(),
                        True
                    ))

            # Cargar dim_driver
            driver_records = df[[
                'driver_id',
                'employee_code',
                'first_name',
                'last_name',
                'license_number',
                'license_expiry',
                'driver_phone',
                'hire_date',
                'driver_status',
                'scheduled_datetime'
            ]].drop_duplicates(subset=['driver_id'])
            for _, row in driver_records.iterrows():
                driver_key = int(row['driver_id'])
                hire_date = pd.to_datetime(row['hire_date'], errors='coerce')
                scheduled_date = pd.to_datetime(row['scheduled_datetime'], errors='coerce')
                experience_months = None
                if not pd.isna(hire_date) and not pd.isna(scheduled_date):
                    experience_months = max(0,
                        (scheduled_date.year - hire_date.year) * 12 +
                        (scheduled_date.month - hire_date.month)
                    )
                cursor.execute("""
                    UPDATE dim_driver
                    SET driver_id = %s,
                        employee_code = %s,
                        full_name = %s,
                        license_number = %s,
                        license_expiry = %s,
                        phone = %s,
                        hire_date = %s,
                        experience_months = %s,
                        status = %s,
                        performance_category = %s,
                        valid_from = %s,
                        valid_to = %s,
                        is_current = %s
                    WHERE driver_key = %s
                """, (
                    row['driver_id'],
                    row['employee_code'],
                    f"{row['first_name']} {row['last_name']}",
                    row['license_number'],
                    row['license_expiry'],
                    row['driver_phone'],
                    row['hire_date'],
                    experience_months,
                    row['driver_status'],
                    'Regular',
                    scheduled_date.date() if not pd.isna(scheduled_date) else None,
                    datetime(9999, 12, 31).date(),
                    True,
                    driver_key
                ))
                if cursor.rowcount == 0:
                    cursor.execute("""
                        INSERT INTO dim_driver (
                            driver_key, driver_id, employee_code, full_name,
                            license_number, license_expiry, phone, hire_date,
                            experience_months, status, performance_category,
                            valid_from, valid_to, is_current
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, (
                        driver_key,
                        row['driver_id'],
                        row['employee_code'],
                        f"{row['first_name']} {row['last_name']}",
                        row['license_number'],
                        row['license_expiry'],
                        row['driver_phone'],
                        row['hire_date'],
                        experience_months,
                        row['driver_status'],
                        'Regular',
                        scheduled_date.date() if not pd.isna(scheduled_date) else None,
                        datetime(9999, 12, 31).date(),
                        True
                    ))

            # Cargar dim_route
            route_records = df[[
                'route_id',
                'route_code',
                'origin_city',
                'destination_city',
                'distance_km',
                'estimated_duration_hours',
                'toll_cost'
            ]].drop_duplicates(subset=['route_id'])
            for _, row in route_records.iterrows():
                route_key = int(row['route_id'])
                route_type = 'Urbana' if row['distance_km'] <= 100 else 'Interurbana' if row['distance_km'] <= 300 else 'Rural'
                if row['estimated_duration_hours'] is not None and not pd.isna(row['estimated_duration_hours']):
                    difficulty_level = 'Fácil' if row['estimated_duration_hours'] <= 2 else 'Medio' if row['estimated_duration_hours'] <= 5 else 'Difícil'
                else:
                    difficulty_level = 'Medio'
                cursor.execute("""
                    UPDATE dim_route
                    SET route_id = %s,
                        route_code = %s,
                        origin_city = %s,
                        destination_city = %s,
                        distance_km = %s,
                        estimated_duration_hours = %s,
                        toll_cost = %s,
                        difficulty_level = %s,
                        route_type = %s
                    WHERE route_key = %s
                """, (
                    row['route_id'],
                    row['route_code'],
                    row['origin_city'],
                    row['destination_city'],
                    row['distance_km'],
                    row['estimated_duration_hours'],
                    row['toll_cost'],
                    difficulty_level,
                    route_type,
                    route_key
                ))
                if cursor.rowcount == 0:
                    cursor.execute("""
                        INSERT INTO dim_route (
                            route_key, route_id, route_code, origin_city,
                            destination_city, distance_km,
                            estimated_duration_hours, toll_cost,
                            difficulty_level, route_type
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, (
                        route_key,
                        row['route_id'],
                        row['route_code'],
                        row['origin_city'],
                        row['destination_city'],
                        row['distance_km'],
                        row['estimated_duration_hours'],
                        row['toll_cost'],
                        difficulty_level,
                        route_type
                    ))

            # Cargar dim_customer (nuevos clientes)
            customers = df[['customer_name']].drop_duplicates()
            cursor.execute("SELECT COALESCE(MAX(customer_key), 0) FROM dim_customer")
            next_customer_key = cursor.fetchone()[0] + 1
            for _, row in customers.iterrows():
                city = df[df['customer_name'] == row['customer_name']]['destination_city'].iloc[0]
                cursor.execute("""
                    UPDATE dim_customer
                    SET city = %s
                    WHERE customer_name = %s
                """, (city, row['customer_name']))
                if cursor.rowcount == 0:
                    cursor.execute("""
                        INSERT INTO dim_customer (
                            customer_key, customer_name, customer_type, city,
                            first_delivery_date, total_deliveries, customer_category
                        ) VALUES (%s, %s, 'Individual', %s, CURRENT_DATE(), 0, 'Regular')
                    """, (next_customer_key, row['customer_name'], city))
                    next_customer_key += 1
            
            self.sf_conn.commit()
            logging.info(" Dimensiones actualizadas")
            
        except Exception as e:
            logging.error(f" Error cargando dimensiones: {e}")
            self.sf_conn.rollback()
            self.metrics['errors'] += 1
    
    def load_facts(self, df: pd.DataFrame):
        """Cargar hechos en Snowflake"""
        logging.info(" Cargando tabla de hechos...")
        
        cursor = self.sf_conn.cursor()
        
        try:
            # Preparar datos para inserción
            fact_data = []
            for _, row in df.iterrows():
                # Obtener keys de dimensiones
                date_key = int(pd.to_datetime(row['scheduled_datetime']).strftime('%Y%m%d'))
                scheduled_time_key = pd.to_datetime(row['scheduled_datetime']).hour * 100
                delivered_time_key = pd.to_datetime(row['delivered_datetime']).hour * 100
                
                fact_data.append((
                    date_key,
                    scheduled_time_key,
                    delivered_time_key,
                    row['vehicle_id'],  # Simplificado, debería buscar vehicle_key
                    row['driver_id'],   # Simplificado, debería buscar driver_key
                    row['route_id'],    # Simplificado, debería buscar route_key
                    1,  # customer_key placeholder
                    row['delivery_id'],
                    row['trip_id'],
                    row['tracking_number'],
                    row['package_weight_kg'],
                    row['distance_km'],
                    row['fuel_consumed_liters'],
                    row['delivery_time_minutes'],
                    row['delay_minutes'],
                    row['deliveries_per_hour'],
                    row['fuel_efficiency_km_per_liter'],
                    row['cost_per_delivery'],
                    row['revenue_per_delivery'],
                    row['is_on_time'],
                    False,  # is_damaged
                    row['recipient_signature'],
                    row['delivery_status'],
                    self.batch_id
                ))
            
            # Insertar en batch
            cursor.executemany("""
                INSERT INTO fact_deliveries (
                    date_key, scheduled_time_key, delivered_time_key,
                    vehicle_key, driver_key, route_key, customer_key,
                    delivery_id, trip_id, tracking_number,
                    package_weight_kg, distance_km, fuel_consumed_liters,
                    delivery_time_minutes, delay_minutes, deliveries_per_hour,
                    fuel_efficiency_km_per_liter, cost_per_delivery, revenue_per_delivery,
                    is_on_time, is_damaged, has_signature, delivery_status,
                    etl_batch_id
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, fact_data)
            
            self.sf_conn.commit()
            self.metrics['records_loaded'] = len(fact_data)
            logging.info(f" Cargados {len(fact_data)} registros en fact_deliveries")
            
        except Exception as e:
            logging.error(f" Error cargando hechos: {e}")
            self.sf_conn.rollback()
            self.metrics['errors'] += 1
    
    def run_etl(self):
        """Ejecutar pipeline ETL completo"""
        start_time = datetime.now()
        logging.info(f" Iniciando ETL - Batch ID: {self.batch_id}")
        
        try:
            # Conectar
            if not self.connect_databases():
                return
            
            # ETL
            df = self.extract_daily_data()
            if not df.empty:
                df_transformed = self.transform_data(df)
                if not df_transformed.empty:
                    self.load_dimensions(df_transformed)
                    self.load_facts(df_transformed)
            
            # Calcular totales para reportes
            self._calculate_daily_totals()
            
            # Cerrar conexiones
            self.close_connections()
            
            # Log final
            duration = (datetime.now() - start_time).total_seconds()
            logging.info(f" ETL completado en {duration:.2f} segundos")
            logging.info(f" Métricas: {json.dumps(self.metrics, indent=2)}")
            
        except Exception as e:
            logging.error(f" Error fatal en ETL: {e}")
            self.metrics['errors'] += 1
            self.close_connections()
    
    def _calculate_daily_totals(self):
        """Pre-calcular totales para reportes rápidos"""
        cursor = self.sf_conn.cursor()
        
        try:
            # Crear tabla de totales si no existe   #TO DO#
            cursor.execute("""
            CREATE TABLE IF NOT EXISTS daily_totals (
        batch_id INT,
        load_date DATE DEFAULT CURRENT_DATE(),
        total_deliveries INT,
        total_on_time INT,
        total_delayed INT,
        avg_delivery_time_minutes DECIMAL(10,2),
        total_revenue DECIMAL(15,2),
        total_fuel_consumed DECIMAL(10,2)
    )
                            
            """)
            
            # Insertar totales del día  #TO DO#
            cursor.execute("""
            
   INSERT INTO daily_totals (
        batch_id,
        total_deliveries,
        total_on_time,
        total_delayed,
        avg_delivery_time_minutes,
        total_revenue,
        total_fuel_consumed
    )
    SELECT 
        %s,
        COUNT(*),
        SUM(CASE WHEN is_on_time = TRUE THEN 1 ELSE 0 END),
        SUM(CASE WHEN is_on_time = FALSE THEN 1 ELSE 0 END),
        AVG(delivery_time_minutes),
        SUM(revenue_per_delivery),
        SUM(fuel_consumed_liters)
    FROM fact_deliveries
    WHERE etl_batch_id = %s
            """, (self.batch_id, self.batch_id,))
            
            self.sf_conn.commit()
            logging.info(" Totales diarios calculados")
            
        except Exception as e:
            logging.error(f" Error calculando totales: {e}")
    

#-----------------------------------------------------------------------------



    def close_connections(self):
        """Cerrar conexiones a bases de datos"""
        if self.pg_conn:
            self.pg_conn.close()
        if self.sf_conn:
            self.sf_conn.close()
        logging.info(" Conexiones cerradas")

def job():
    """Función para programar con schedule"""
    etl = FleetLogixETL()
    etl.run_etl()

def main():
    """Función principal - Automatización diaria"""
    logging.info(" Pipeline ETL FleetLogix iniciado")
    
    # Programar ejecución diaria a las 2:00 AM
    schedule.every().day.at("02:00").do(job)
    
    logging.info(" ETL programado para ejecutarse diariamente a las 2:00 AM")
    logging.info("Presiona Ctrl+C para detener")
    
    # Ejecutar una vez al inicio (para pruebas)
    job()
    
    # Loop infinito esperando la hora programada
    while True:
        schedule.run_pending()
        time.sleep(60)  # Verificar cada minuto

if __name__ == "__main__":
    main()