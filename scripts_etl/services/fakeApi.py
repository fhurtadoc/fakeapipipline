import os
import requests

class FakeApiService:
    
    def __init__(self):
        self.url= os.getenv("FAKE_API_URL")
        


    def get(self, endpoint):
        
        url_endpoint=f"{self.url}{endpoint}"         
        response=requests.get(url_endpoint)
        return response   
        

    
