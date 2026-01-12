import pandas as pd
import requests
from services.minio import Minio_service
from datetime import datetime
from io import BytesIO
import os
from services.fakeApi import FakeApiService

class ProductPipeline:
    def __init__(self):        
        self.df = None        
        self.Api_service=FakeApiService()
        self.endpoint="products"
        self.Error=False
        self.Error_msm=""
    
    def extract(self):
        try:        
            data = self.Api_service.get(self.endpoint).json()
            self.df = pd.DataFrame(data)
            return self
        except (ValueError, NameError) as e: 
            self.Error=True
            self.Error_msm=f"Error in Extract {data}"  
            return self
             
    def transform(self):
        #we make the transformation, change the name of colums and aply into the data frame
        try:
            df = self.df.copy()
            df = df.rename(columns={
                "id": "product_id",
                "title": "name",
                "price": "price_usd",
                "image": "image_url"
            })       
            df["load_timestamp"] = datetime.utcnow().isoformat()
            self.df = df
            return self
        except (ValueError, NameError) as e: 
            self.Error=True 
            self.Error_msm=f"Error in Transformation: {e}"  
            return self 
    """def load(self, filepath="products.parquet"):
        self.df.to_parquet(filepath, index=False)
        # save  parquet in monio   
        file_size = os.path.getsize(filepath)        
        newMinio=Minio_service()
        MinioClient=newMinio.get_client()
        bucket_name="fakeStore"
        object_name="data/Product.parquet"
        # we trying to open the file and save in the minio before to loading in the data werehouse
        with open(filepath, "rb") as file_data:       
            MinioClient.put_object(
                bucket_name=bucket_name,
                object_name= object_name,
                data=file_data,
                length=file_size,
                content_type="application/octet-stream"
            ) 
        print(f"✅ save a : {object_name} ({file_size} bytes) -> {bucket_name}")
        return self"""

  
    
    def load(self,): 
        try:       
            buffer = BytesIO()
            self.df.to_parquet(buffer, index=False)
            buffer.seek(0)
            file_size=buffer.getbuffer().nbytes
            # save  parquet in monio 
            newMinio=Minio_service()
            MinioClient=newMinio.get_client()
            bucket_name="fake.store"
            object_name="data/Product.parquet"
            # we trying to open the file and save in the minio before to loading in the data werehouse
            MinioClient.put_object(
                    bucket_name=bucket_name,
                    object_name= object_name,
                    data=buffer,
                    length=file_size,
                    content_type="application/octet-stream"
            ) 
            #print(f"✅ save a : {object_name} ({file_size} bytes) -> {bucket_name}")
            return self
        except (ValueError, NameError) as e: 
            self.Error=True
            self.Error_msm=f"Error when tried it to save a parquet  {e}"
            return self


