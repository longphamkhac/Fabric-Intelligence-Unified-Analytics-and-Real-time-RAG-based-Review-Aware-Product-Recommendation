import pyodbc

### SQL Database
SQL_SERVER = "lv223eckvrre3dcq6ckwbe47p4-ijthdqtzob3e3htemu4lm6joay.database.fabric.microsoft.com"
SQL_DATABASE = "amazonDB-22aa7b2f-9838-42d2-a97c-891d79055bfd"
USERNAME = "LongPham@ArizonaStateUniversity827.onmicrosoft.com"
PASSWORD = "123456aA@"

SCHEMA = "datamarts"
TABLE = "mart_parent_products"

class FabricSQLClient:
    def __init__(self, server, database, username, password, port="1433"):
        self.server = server
        self.database = database
        self.username = username
        self.password = password
        self.port = port
        self.conn = self.create_conn()   # 🔑 keep the connection open

    def create_conn(self):
        conn_str = (
            f"DRIVER={{ODBC Driver 18 for SQL Server}};"
            f"SERVER={self.server},{self.port};"
            f"DATABASE={self.database};"
            f"UID={self.username};"
            f"PWD={self.password};"
            f"ENCRYPT=yes;"
            f"TrustServerCertificate=no;"
            f"Authentication=ActiveDirectoryPassword;"
        )
        return pyodbc.connect(conn_str, timeout=30)

    def read_query(self, query):
        cursor = self.conn.cursor()
        cursor.execute(query)
        rows = cursor.fetchall()
        columns = [column[0] for column in cursor.description]
        print(f"[INFO] Columns: {columns}")
        for row in rows:
            print(f"[INFO] Rows: {row}")

        return rows, columns

    def write_query(self, query, data=None):
        cursor = self.conn.cursor()
        cursor.execute(query) if data is None else cursor.execute(query, data)
        self.conn.commit()
        print("[INFO] Write SQL query executed successfully !!!")

    def close(self):
        self.conn.close()

if __name__ == "__main__":
    # Use your connection string details
    client = FabricSQLClient(
        server=SQL_SERVER,
        database=SQL_DATABASE,
        username=USERNAME,
        password=PASSWORD
    )
    # Test connection
    client.create_conn()
    print("[INFO] Connect DB successfully !!!")

    client.read_query(f"""
        SELECT *
        FROM [{SQL_DATABASE}].[{SCHEMA}].[{TABLE}]
        WHERE parent_product_id = 'B085BB7B1M'
    """)