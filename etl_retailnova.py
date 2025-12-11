import pandas as pd
import mysql.connector
import json
from datetime import datetime
import locale
import warnings
from pandas.io import sql

# Suprimir advertencias de SQLAlchemy (si no se usa engine)
warnings.filterwarnings('ignore', category=UserWarning, module='pandas.io.sql')

# Configurar el locale para que los nombres de día/mes salgan en español (si es necesario)
try:
    locale.setlocale(locale.LC_TIME, 'es_ES.UTF8')
except locale.Error:
    try:
        locale.setlocale(locale.LC_TIME, 'es_ES')
    except locale.Error:
        pass 

# CONFIGURACIÓN DE CONEXIÓN Y ARCHIVOS
DB_CONFIG = {
    'host': '192.168.1.73',      
    'user': 'retailnova', 
    'password': 'retailnova', 
    'database': 'dwh_retailnova'
}

CSV_FILE = 'ventas.csv'
JSON_FILE = 'ventas.json'

# FUNCIONES DE UTILIDAD (Conexión, Carga, y Validación)

def get_db_connection():
    """Establece la conexión a la base de datos MariaDB."""
    try:
        conn = mysql.connector.connect(**DB_CONFIG)
        print(f"Conexión a '{DB_CONFIG['database']}' establecida exitosamente.")
        return conn
    except mysql.connector.Error as err:
        print(f"Error al conectar a MariaDB: {err}")
        return None

def load_data_to_db(conn, table_name, df, columns):
    """Carga los datos de un DataFrame en una tabla específica usando INSERT IGNORE."""
    if df.empty:
        print(f"Advertencia: DataFrame para {table_name} está vacío. Saltando la carga.")
        return
        
    cursor = conn.cursor()
    
    cols_str = ', '.join(columns)
    vals_str = ', '.join(['%s'] * len(columns))
    insert_stmt = f"INSERT IGNORE INTO {table_name} ({cols_str}) VALUES ({vals_str})"
    
    # Prepara los datos: Conversión a lista de tuplas de tipos nativos de Python
    data_to_insert = [tuple(row) for row in df[columns].values]
    
    try:
        cursor.executemany(insert_stmt, data_to_insert)
        conn.commit()
        print(f"{cursor.rowcount} registros nuevos cargados en {table_name}.")
    except mysql.connector.Error as err:
        print(f"Error al cargar datos en {table_name}: {err}")
        conn.rollback()
    finally:
        cursor.close()

def run_validation_queries(conn):
    """Ejecuta las consultas de validación y muestra los resultados en formato Markdown."""
    print("\n" + "="*60)
    print("RESULTADOS DE VALIDACIÓN DEL DATA WAREHOUSE")
    print("="*60)

    # Consulta 1: Ventas Totales por Día
    query_1 = """
    SELECT
        t.fecha,
        SUM(f.monto_total) AS Ventas_Totales
    FROM
        fact_ventas f
    JOIN
        dim_tiempo t ON f.tiempo_key = t.tiempo_key
    GROUP BY
        t.fecha
    ORDER BY
        t.fecha;
    """
    print("\n--- 1. VENTAS TOTALES POR DÍA ---")
    try:
        df_q1 = pd.read_sql(query_1, conn)
        # Formateo de fechas para mejor visualización
        df_q1['fecha'] = pd.to_datetime(df_q1['fecha']).dt.strftime('%Y-%m-%d')
        print(df_q1.to_markdown(index=False))
    except Exception as e:
        print(f"Error al ejecutar Consulta 1. Asegúrate de que las tablas estén cargadas. Detalle: {e}")

    # Consulta 2: Productos Más Vendidos (por Cantidad)
    query_2 = """
    SELECT
        p.nombre_producto,
        p.categoria,
        SUM(f.cantidad) AS Cantidad_Total_Vendida
    FROM
        fact_ventas f
    JOIN
        dim_producto p ON f.producto_key = p.producto_key
    GROUP BY
        p.nombre_producto, p.categoria
    ORDER BY
        Cantidad_Total_Vendida DESC
    LIMIT 5;
    """
    print("\n--- 2. TOP 5 PRODUCTOS MÁS VENDIDOS (por Cantidad) ---")
    try:
        df_q2 = pd.read_sql(query_2, conn)
        print(df_q2.to_markdown(index=False))
    except Exception as e:
        print(f"Error al ejecutar Consulta 2. Asegúrate de que las tablas estén cargadas. Detalle: {e}")


    # Consulta 3: Número de Clientes por Comuna (o Ciudad)
    query_3 = """
    SELECT
        comuna,
        COUNT(cliente_key) AS Total_Clientes
    FROM
        dim_cliente
    GROUP BY
        comuna
    ORDER BY
        Total_Clientes DESC;
    """
    print("\n--- 3. NÚMERO DE CLIENTES POR COMUNA ---")
    try:
        df_q3 = pd.read_sql(query_3, conn)
        print(df_q3.to_markdown(index=False))
    except Exception as e:
        print(f"Error al ejecutar Consulta 3. Asegúrate de que las tablas estén cargadas. Detalle: {e}")
    
    print("\n" + "="*60)


# PROCESO ETL

def extract_data():
    """Extrae datos de CSV y JSON y los consolida."""
    print("--- 1. Extracción (Extract) ---")
    try:
        # Extraer CSV
        df_csv = pd.read_csv(CSV_FILE)
        
        # Extraer JSON
        with open(JSON_FILE, 'r') as f:
            data_json = json.load(f)
        df_json = pd.DataFrame(data_json)
        
        # Combinar y desduplicar a nivel de registro de venta
        df_combined = pd.concat([df_csv, df_json], ignore_index=True).drop_duplicates()
        
        # Normalizar el formato de fecha y manejar nulos (Transformación inicial)
        df_combined['fecha'] = pd.to_datetime(df_combined['fecha'], errors='coerce')
        df_combined.dropna(subset=['fecha'], inplace=True)
        
        print(f"Total de registros de ventas limpios extraídos: {len(df_combined)}")
        return df_combined
        
    except FileNotFoundError as e:
        print(f"Error: Uno de los archivos fuente no fue encontrado: {e}")
        return pd.DataFrame()
    except Exception as e:
        print(f"Error durante la extracción: {e}")
        return pd.DataFrame()


def transform_and_load(df_raw, conn):
    """Realiza la transformación y carga de datos."""
    if df_raw.empty or conn is None:
        return

    # T+L A. dim_tiempo

    print("\n--- 2. T+L A. dim_tiempo ---")
    df_tiempo = df_raw[['fecha']].drop_duplicates().sort_values(by='fecha')
    
    # Atributos de la dimensión
    df_tiempo['anio'] = df_tiempo['fecha'].dt.year
    df_tiempo['mes'] = df_tiempo['fecha'].dt.month
    df_tiempo['dia'] = df_tiempo['fecha'].dt.day
    df_tiempo['nombre_dia'] = df_tiempo['fecha'].dt.day_name()
    df_tiempo['nombre_mes'] = df_tiempo['fecha'].dt.month_name()
    df_tiempo['tiempo_key'] = df_tiempo['fecha'].dt.strftime('%Y%m%d').astype(int)
    df_tiempo['fecha'] = df_tiempo['fecha'].dt.date 
    
    # Aseguramos que tiempo_key sea int nativo de Python para el conector
    df_tiempo['tiempo_key'] = df_tiempo['tiempo_key'].apply(int) 

    load_data_to_db(conn, 'dim_tiempo', df_tiempo, 
                    ['tiempo_key', 'fecha', 'anio', 'mes', 'dia', 'nombre_dia', 'nombre_mes'])

    # T+L B. dim_producto
   
    print("\n--- 2. T+L B. dim_producto ---")

    df_productos = df_raw[['producto', 'categoria']].drop_duplicates().copy()
    
    df_productos['nombre_producto'] = df_productos['producto'].str.title()
    df_productos['categoria'] = df_productos['categoria'].str.title()
    df_productos['nombre_producto_nk'] = df_productos['nombre_producto']
    
    load_data_to_db(conn, 'dim_producto', df_productos, 
                    ['nombre_producto', 'categoria', 'nombre_producto_nk']) 

    # T+L C. dim_cliente
   
    print("\n--- 2. T+L C. dim_cliente ---")
    
    df_clientes = df_raw.sort_values(by='fecha').drop_duplicates(subset=['cliente', 'ciudad']).copy()
    
    df_clientes.rename(columns={'ciudad': 'comuna'}, inplace=True)
    
    df_clientes['nombre'] = df_clientes['cliente'].str.title()
    df_clientes['comuna'] = df_clientes['comuna'].str.title()
    df_clientes['fecha_registro'] = df_clientes['fecha'].dt.date
    
    load_data_to_db(conn, 'dim_cliente', df_clientes, 
                    ['nombre', 'comuna', 'fecha_registro'])
    
    
    # T+L D. fact_ventas (Hechos)

    print("\n--- 2. T+L D. fact_ventas (Hechos) ---")
    
    df_fact = df_raw.copy()
    df_fact['monto_total'] = df_fact['cantidad'] * df_fact['precio_unitario']
    
    # 1. Preparar claves naturales estandarizadas
    df_fact['nombre_cliente_nk'] = df_fact['cliente'].str.title()
    df_fact['comuna'] = df_fact['ciudad'].str.title()
    df_fact['nombre_producto_nk'] = df_fact['producto'].str.title()
    df_fact['tiempo_key'] = df_fact['fecha'].dt.strftime('%Y%m%d').astype(int)
    
    # 2. Recuperar claves de las Dimensiones (Usamos MERGE en Pandas)
    
    # Cliente
    df_clientes_map = pd.read_sql("SELECT cliente_key, nombre, comuna FROM dim_cliente", conn)
    df_fact = pd.merge(df_fact, df_clientes_map, 
                       left_on=['nombre_cliente_nk', 'comuna'], 
                       right_on=['nombre', 'comuna'], 
                       how='left')
    df_fact.rename(columns={'cliente_key': 'cliente_key_fk'}, inplace=True)
    
    # Producto
    df_productos_map = pd.read_sql("SELECT producto_key, nombre_producto_nk FROM dim_producto", conn)
    df_fact = pd.merge(df_fact, df_productos_map, 
                       left_on='nombre_producto_nk', 
                       right_on='nombre_producto_nk', 
                       how='left')
    df_fact.rename(columns={'producto_key': 'producto_key_fk'}, inplace=True)
    
    # 3. Filtrar, tipar y cargar
    df_fact.dropna(subset=['cliente_key_fk', 'producto_key_fk'], inplace=True)
    
    df_fact_load = df_fact[[
        'cliente_key_fk', 'producto_key_fk', 'tiempo_key', 'cantidad', 'monto_total'
    ]].rename(columns={
        'cliente_key_fk': 'cliente_key', 
        'producto_key_fk': 'producto_key'
    })
    
    # ⚡️ CONVERSIÓN CRÍTICA: Convertir tipos de NumPy a int/float nativos de Python 
    for col in ['cliente_key', 'producto_key', 'tiempo_key', 'cantidad']:
        df_fact_load[col] = df_fact_load[col].apply(int)
        
    df_fact_load['monto_total'] = df_fact_load['monto_total'].apply(float)
    
    load_data_to_db(conn, 'fact_ventas', df_fact_load, 
                    ['cliente_key', 'producto_key', 'tiempo_key', 'cantidad', 'monto_total'])

# 4. EJECUCIÓN PRINCIPAL

if __name__ == '__main__':
    # Si las dimensiones ya fueron cargadas (0 registros nuevos), se saltan.
    # Es recomendable vaciar las tablas con TRUNCATE TABLE antes de la primera carga.
    
    df_raw_data = extract_data()

    if not df_raw_data.empty:
        conn = get_db_connection()

        if conn:
            print("\n--- INICIANDO PROCESO ETL ---")
            transform_and_load(df_raw_data, conn)
            
            # Validación y Reporte Final
            run_validation_queries(conn)
            
            conn.close()
            print("\nProceso ETL Finalizado. Conexión cerrada.")