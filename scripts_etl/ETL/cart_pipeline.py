import pandas as pd
from datetime import datetime
from io import BytesIO
from services.minio import Minio_service
from services.fakeApi import FakeApiService
from services.db import Database_service


class CartPipeline:
    def __init__(self, api_url=None):
        self.df = None
        self.df_prod_in_cart=None
        self.Api_service = FakeApiService()
        self.endpoint = "carts"
        self.Error=False
        self.Error_msm=""
        self.db_conection=Database_service()

    def extract(self):
        try:
            data = self.Api_service.get(self.endpoint).json()
            self.df = pd.DataFrame(data)
            return self
        except ValueError:
            self.Error=True
            self.Error_msm=f"Error in Extract {data}"  
            return self
    
    def transform(self):
        try: 
            df = self.df.copy()
            # Renombrar columnas
            df = df.rename(columns={
                "id": "cart_id",
                "userId": "user_id"
            })            
            # Convertir fechas a formato ISO
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                    
            # Añadir timestamp de carga
            df["load_timestamp"] = datetime.utcnow().isoformat()
            self.df = df
            return self    
        except (ValueError, NameError) as e: 
            self.Error=True 
            self.Error_msm=f"Error in Transformation: {e}"  
            return self     
            
    def transform_df_prod_in_cart(self):
        try:
            # Explota los productos (cada producto en una fila)
            df_temp = self.df.explode("products").reset_index(drop=True)

            # Aplana productos y agrega prefijo product_
            df_products = pd.concat(
                [
                    df_temp.drop(columns=["products"]),
                    df_temp["products"].apply(lambda x: pd.Series(x).add_prefix("product_"))
                ],
                axis=1
            )

            # Renombrar IDs
            df_products = df_products.rename(columns={
                "id": "id_cart",            # ID del carrito
                "product_id": "id_product"  # ID del producto
            })

            # Crear un id único por fila
            df_products.insert(0, "id_unique", range(1, len(df_products) + 1))

            # Timestamp de carga
            df_products["load_timestamp"] = datetime.utcnow().isoformat()

            # Guardar resultado en el atributo de clase
            self.df_prod_in_cart = df_products
            return self

        except (ValueError, NameError) as e:
            self.Error = True
            self.Error_msm = f"Error in create a fact from carts: {e}"
            return self


    def load(self):
        try:    
            buffer = BytesIO()

            #insert into database 
            self.db_conection.engine(self.endpoint, self.df)
            self.db_conection.engine("prod_in_cart", self.df_prod_in_cart)

            self.df.to_parquet(buffer, index=False)
            buffer.seek(0)
            file_size = buffer.getbuffer().nbytes

            # Guardar en MinIO
            newMinio = Minio_service()
            MinioClient = newMinio.get_client()
            bucket_name = "fake.store"
            object_name = "data/Cart.parquet"

            MinioClient.put_object(
                bucket_name=bucket_name,
                object_name=object_name,
                data=buffer,
                length=file_size,
                content_type="application/octet-stream"
            )

            buffer2 = BytesIO()
            self.df_prod_in_cart.to_parquet(buffer, index=False)
            buffer2.seek(0)
            file2_size = buffer2.getbuffer().nbytes
            object2_name = "data/facts.parquet"
            
            MinioClient.put_object(
                bucket_name=bucket_name,
                object_name=object2_name,
                data=buffer2,
                length=file2_size,
                content_type="application/octet-stream"

            )
            #print(f"✅ Guardado en: {object_name, object2_name} ({file_size, file2_size } bytes) -> {bucket_name}")
            return self
        except (ValueError, NameError) as e: 
            self.Error=True
            self.Error_msm=f"Error when tried it to save a parquet  {e}"
            return self
        
        


    def update_data(self):
        print("we working in it")
        return self
