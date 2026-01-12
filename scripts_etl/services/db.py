import os
from sqlalchemy import create_engine
import pandas as pd


class Database_service:
    
    def __init__(self):
        
        self.host="db"
        self.port="5436"
        self.database=os.getenv("POSTGRES_DB")
        self.user=os.getenv("POSTGRES_USER")
        self.password=os.getenv("POSTGRES_PASSWORD")
        self.engine=None
        

    def connection(self):
        try:
           self.engine = create_engine(
                f"postgresql+psycopg2://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"
            )   
        except Exception as e:
            print(f"Error al conectar: {e}")


    
    def insert_dataframe(self, table_name, df, if_exists="append"):
        try:
            df.to_sql(table_name, self.engine, index=False, if_exists=if_exists)
        except Exception as e:
           print(f"Error al conectar: {e}")

    def query(self, sql):
        return pd.read_sql(sql, self.engine)
        
        