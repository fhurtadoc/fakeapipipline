import unittest
from unittest.mock import patch, MagicMock
import pandas as pd
from pandas.testing import assert_frame_equal
from ETL.cart_pipeline import CartPipeline  # Asegúrate que el path sea correcto
from datetime import datetime


class TestCartPipelineTransformMock(unittest.TestCase):

    def setUp(self):
        self.pipeline = CartPipeline()
        self.mock_data = [
            {
                "id": 0,
                "userId": 0,
                "products": [
                    {
                        "id": 0,
                        "title": "string",
                        "price": 0.1,
                        "description": "string",
                        "category": "string",
                        "image": "http://example.com",
                    },
                    {
                        "id": 1,
                        "title": "string",
                        "price": 0.1,
                        "description": "string",
                        "category": "string",
                        "image": "http://example.com",
                    },
                ],
            },
            {
                "id": 1,
                "userId": 1,
                "products": [
                    {
                        "id": 1,
                        "title": "string",
                        "price": 0.1,
                        "description": "string",
                        "category": "string",
                        "image": "http://example.com",
                    },
                    {
                        "id": 1,
                        "title": "string",
                        "price": 0.1,
                        "description": "string",
                        "category": "string",
                        "image": "http://example.com",
                    },
                ],
            },
        ]

        self.pipeline.df = pd.DataFrame(self.mock_data)

    # 🧪 Test 1: Transform
    def test_transform_should_rename_columns_and_add_timestamp(self):
        result = self.pipeline.transform()

        # ✅shouldn't have errors No debe haber error
        self.assertFalse(result.Error, msg=result.Error_msm)

        # ✅ all colums overwritten done   Columnas renombradas correctamente
        expected_columns = ["cart_id", "user_id", "products", "load_timestamp"]
        for col in expected_columns:
            self.assertIn(col, result.df.columns, msg=f"column missing {col}")

        # ✅ load_timestamp should have been ISO format  debe tener formato ISO
        timestamp = result.df["load_timestamp"].iloc[0]
        self.assertIsInstance(timestamp, str)
        self.assertIn("T", timestamp)

        # ✅the long of DF shouldn't change  La longitud del DF no debe cambiar
        self.assertEqual(len(result.df), 2)

        #print("✅ transform() test passed — columnas:", list(result.df.columns))

    # 🧪 Test 2: Transform products -> fact table
    def test_transform_df_prod_in_cart_should_create_fact_table(self):
        result = self.pipeline.transform_df_prod_in_cart()
        self.assertFalse(result.Error, msg=result.Error_msm)       
        df_result = result.df_prod_in_cart.copy()
        df_result["load_timestamp"] = "mocked-timestamp"

        expected_data = [
            {
                "id_unique": 1,
                "id_cart": 0,
                "userId": 0, 
                "id_product":0,                               
                "product_title": "string",
                "product_price": 0.1,
                "product_description": "string",
                "product_category": "string",
                "product_image": "http://example.com",
                "load_timestamp": "mocked-timestamp",
            },
            {
                "id_unique": 2,
                "id_cart": 0,
                "userId": 0,
                "id_product":1,                                
                "product_title": "string",
                "product_price": 0.1,
                "product_description": "string",
                "product_category": "string",
                "product_image": "http://example.com",
                "load_timestamp": "mocked-timestamp",
            },
            {
                "id_unique": 3,
                "id_cart": 1,
                "userId": 0,
                "id_product":1,
                "userId": 1,
                "product_title": "string",
                "product_price": 0.1,
                "product_description": "string",
                "product_category": "string",
                "product_image": "http://example.com",
                "load_timestamp": "mocked-timestamp",
            },
            {
                "id_unique":4,
                "id_cart": 1,
                "userId": 1,                
                "id_product":1,               
                "product_title": "string",
                "product_price": 0.1,
                "product_description": "string",
                "product_category": "string",
                "product_image": "http://example.com",
                "load_timestamp": "mocked-timestamp",
            },
        ]
        #print(df_result.columns)
        expected_df = pd.DataFrame(expected_data)
        df_result = df_result[expected_df.columns]
        df_result = df_result.sort_values("id_unique").reset_index(drop=True)
        expected_df = expected_df.sort_values("id_unique").reset_index(drop=True)
        assert_frame_equal(df_result, expected_df)
        #print("✅ transform_df_prod_in_cart() genera exactamente el DataFrame esperado.")

    # 🧪 Test 3: Load (mocked MinIO)
    @patch("ETL.cart_pipeline.Minio_service") 
    def test_load_should_not_raise_error(self, MockMinioService):
        mock_client = MagicMock()
        mock_service_instance = MagicMock()
        mock_service_instance.get_client.return_value = mock_client
        MockMinioService.return_value = mock_service_instance

        pipeline = CartPipeline()
        pipeline.df = pd.DataFrame({"cart_id": [1], "user_id": [1]})
        pipeline.df_prod_in_cart = pd.DataFrame({"id_unique": [1], "id_cart": [1]})

        result = pipeline.load()

        self.assertFalse(result.Error, msg=f"Unexpected error: {result.Error_msm}")
        self.assertEqual(mock_client.put_object.call_count, 2)

        #print("✅ load() ejecutado correctamente sin errores y con llamadas válidas a MinIO.")


if __name__ == "__main__":
    unittest.main()
