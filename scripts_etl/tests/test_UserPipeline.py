import unittest
from unittest.mock import patch, MagicMock
from pandas.testing import assert_frame_equal
from ETL.user_pipeline import UserPipeline
import pandas as pd
from datetime import datetime

class TestUsersPipelineTransformMock(unittest.TestCase):

    def setUp(self):
        self.pipeline=UserPipeline()
        self.mock_data=[
        {
            "id": 0,
            "username": "string",
            "email": "string",
            "password": "string"
        },
        {
            "id": 1,
            "username": "string",
            "email": "string",
            "password": "string"
        }
        ]
        self.pipeline.df=pd.DataFrame(self.mock_data)

    def test_transform_should_rename_columns_and_add_timestamps(self):
        result=self.pipeline.transform()

        self.assertFalse(result.Error, msg=result.Error_msm)
        except_columns=["user_id", "username", "email", "password"]
        for col in except_columns:
            self.assertIn(col, result.df.columns, msg=f"column missiong {col}")

        timestamp=result.df["load_timestamp"].iloc[0]
        self.assertIsInstance(timestamp, str)
        self.assertIn("T", timestamp)
        self.assertEqual(len(result.df), 2)
        #print("✅ transform() test passed — columnas:", list(result.df.columns))  

    @patch("ETL.user_pipeline.Minio_service")
    def test_load_should_not_raise_error(self, MockMinioService ):
        mock_client=MagicMock()
        mock_service_instance=MagicMock()
        mock_service_instance.get_client.return_value=mock_client
        MockMinioService.return_value=mock_service_instance

        pipeline=UserPipeline()
        pipeline.df = pd.DataFrame({"id": [1], "user_name": [1]})
        result=pipeline.load()

        self.assertFalse(result.Error, msg=f"Unexpected error: {result.Error_msm}")
        self.assertEqual(mock_client.put_object.call_count, 1)



