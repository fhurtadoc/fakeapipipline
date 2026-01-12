import unittest
from unittest.mock import patch, MagicMock
from pandas.testing import assert_frame_equal
from ETL.ProductPipeline import ProductPipeline
import pandas as pd
from datetime import datetime


class TestProductsPipelineTransformMock(unittest.TestCase):

    def setUp(self):
        self.pipeline=ProductPipeline()
        self.mock_data = [
            
                {
                    "id": 0,
                    "title": "string",
                    "price": 0.1,
                    "description": "string",
                    "category": "string",
                    "image": "http://example.com"
                },
                {
                    "id": 0,
                    "title": "string",
                    "price": 0.1,
                    "description": "string",
                    "category": "string",
                    "image": "http://example.com"
                }           

        ]
        self.pipeline.df=pd.DataFrame(self.mock_data)

    def test_transform_should_rename_columns_and_add_timestamps(self):
        result=self.pipeline.transform()

        self.assertFalse(result.Error, msg=result.Error_msm)
        expected_columns=["product_id", "name", "price_usd", "image_url"]
        for col in expected_columns:            
            self.assertIn(col, result.df.columns, msg=f"column missing {col}")

        timestamp=result.df["load_timestamp"].iloc[0]
        self.assertIsInstance(timestamp, str)
        self.assertIn("T", timestamp)
        self.assertEqual(len(result.df), 2)
        #print("✅ transform() test passed — columnas:", list(result.df.columns))  

    @patch("ETL.ProductPipeline.Minio_service")
    def test_load_should_not_raise_error(self, MockMinioService ):
        mock_client=MagicMock()
        mock_service_instance=MagicMock()
        mock_service_instance.get_client.return_value=mock_client
        MockMinioService.return_value=mock_service_instance

        pipeline=ProductPipeline()
        pipeline.df = pd.DataFrame({"product_id": [1], "name": [1]})

        result=pipeline.load()

        self.assertFalse(result.Error, msg=f"Unexpected error: {result.Error_msm}")
        self.assertEqual(mock_client.put_object.call_count, 1)



if __name__ == "__main__":
    unittest.main()

