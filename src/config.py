from dataclasses import dataclass
import os

@dataclass
class ParamsConfig:
    # path config
    input_path: str         = os.getenv("INPUT_PATH", "data/legacy_entities.csv")
    output_dir: str         = os.getenv("OUTPUT_DIR", "output")
    shuffle_partitions: int = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
    
    jdbc_url: str           = os.getenv("MYSQL_JDBC_URL", "")
    
    # mysqlacc config
    mysql_table: str        = os.getenv("MYSQL_TABLE", "entities")
    mysql_user: str         = os.getenv("MYSQL_USER", "")
    mysql_password: str     = os.getenv("MYSQL_PASSWORD", "")
    sqlite_path:str         = r"C:\Users\joyce\AppData\Roaming\DBeaverData\workspace6\.metadata\sample-database-sqlite-1\Chinook.db"
    sqlite_table:str = "clean_entities"