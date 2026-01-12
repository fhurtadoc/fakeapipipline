"""def main():
    print("Hola, Fabio — esta es la función main ejecutándose")

# Este bloque se ejecuta solo cuando corres este archivo directamente
if __name__ == "__main__":
    main()"""

import argparse
import sys
from ETL.cart_pipeline import CartPipeline
from ETL.ProductPipeline import ProductPipeline
from ETL.user_pipeline import UserPipeline
import unittest

def first_migration():
    print("Running first migration... (full load)")
    cartData=CartPipeline().extract().transform().transform_df_prod_in_cart().load()
    productData=ProductPipeline().extract().transform().load()
    userData=UserPipeline().extract().transform().load()
   

def main():
    
    parcer=argparse.ArgumentParser(
        description="this is a ETL with arguments for run for diferents ways"
    )
    

    parcer.add_argument(
      "-b", "--beging",
      action="store_true",
      help="this is a flag only when this script need to make a first migration",
    )

    parcer.add_argument(
       "-t", "--test",
       action="store_true",
       help="this is a flag only when this script need validate with unite test"
    )
    args=parcer.parse_args() 

    print(parcer)   

    
    if args.beging:
        first_migration()
    elif args.test:
        loader=unittest.TestLoader()
        suite=loader.discover("tests")
        runner = unittest.TextTestRunner(verbosity=2)
        runner.run(suite)

    else:
        print("⚠️ You must specify a flag: use --begin or --upload")
    

# Este bloque se ejecuta solo cuando corres este archivo directamente
if __name__ == "__main__":
    main()
