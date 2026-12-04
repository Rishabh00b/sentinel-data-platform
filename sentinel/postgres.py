"""PostgreSQL adapter for the transaction repository's parameterized statements."""
import os
from sqlalchemy import create_engine

engine = create_engine(os.environ["DATABASE_URL"], pool_pre_ping=True, pool_size=4, max_overflow=2)

class Connection:
    supports_dimension_cte = True

    def __init__(self):
        self.db = engine.connect()

    def execute(self, sql, parameters=()):
        return self.db.exec_driver_sql(sql.replace("?", "%s"), parameters).mappings()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        if exc_type is None:
            self.db.commit()
        else:
            self.db.rollback()

    def close(self):
        self.db.close()
