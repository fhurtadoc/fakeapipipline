import pandas as pd
from datetime import datetime
from io import BytesIO
from services.minio import Minio_service
from services.fakeApi import FakeApiService

class UserPipeline:
    def __init__(self):
        self.df = None
        self.Api_service = FakeApiService()
        self.endpoint = "users"
        self.Error=False
        self.Error_msm=""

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
            df = df.rename(columns={
                "id": "user_id",
                "username": "username",
                "email": "email",
                "password": "password"
            })
            df["load_timestamp"] = datetime.utcnow().isoformat()
            self.df = df
            return self
        except (ValueError, NameError) as e: 
            self.Error=True 
            self.Error_msm=f"Error in Transformation: {e}"  
            return self 
    """def transform(self):
        df = self.df.copy()
        # Flatten nested dictionaries (address, name, etc.)
        if "name" in df.columns:
            df["first_name"] = df["name"].apply(lambda x: x.get("firstname") if isinstance(x, dict) else None)
            df["last_name"] = df["name"].apply(lambda x: x.get("lastname") if isinstance(x, dict) else None)
        if "address" in df.columns:
            df["city"] = df["address"].apply(lambda x: x.get("city") if isinstance(x, dict) else None)
            df["street"] = df["address"].apply(lambda x: x.get("street") if isinstance(x, dict) else None)
            df["zipcode"] = df["address"].apply(lambda x: x.get("zipcode") if isinstance(x, dict) else None)
        df = df.rename(columns={
            "id": "user_id",
            "email": "email",
            "username": "username",
            "phone": "phone"
        })
        df["load_timestamp"] = datetime.utcnow().isoformat()
        self.df = df
        return self"""

    def load(self):
        try: 
            buffer = BytesIO()
            self.df.to_parquet(buffer, index=False)
            buffer.seek(0)
            file_size = buffer.getbuffer().nbytes

            # Guardar en MinIO
            newMinio = Minio_service()
            MinioClient = newMinio.get_client()
            bucket_name = "fake.store"
            object_name = "data/User.parquet"

            MinioClient.put_object(
                bucket_name=bucket_name,
                object_name=object_name,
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