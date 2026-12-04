from alembic import op
from sentinel.dimensions import DDL

revision = "003"
down_revision = "002"

def upgrade():
    for statement in DDL:
        op.execute(statement)
    op.execute("""
        INSERT INTO customers (id)
        SELECT DISTINCT 'C' || (substring(account FROM 2)::bigint / 2)::text
        FROM transactions ON CONFLICT DO NOTHING
    """)
    op.execute("""
        INSERT INTO accounts (id,customer_id)
        SELECT DISTINCT account, 'C' || (substring(account FROM 2)::bigint / 2)::text
        FROM transactions ON CONFLICT DO NOTHING
    """)
    op.execute("""
        INSERT INTO payment_entities (transaction_id, account_id)
        SELECT id, account FROM transactions ON CONFLICT DO NOTHING
    """)

def downgrade():
    for name in ("payment_entities","devices","merchants","accounts","customers"):
        op.drop_table(name)
