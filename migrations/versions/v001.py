from alembic import op
import sqlalchemy as sa
revision = "001"
down_revision = None

def upgrade():
    op.create_table("transactions",sa.Column("id",sa.Text,primary_key=True),
                    sa.Column("account",sa.Text,nullable=False),sa.Column("payload",sa.Text,nullable=False),
                    sa.Column("assessment",sa.Text,nullable=False))
    op.create_index("by_account","transactions",["account","id"])

def downgrade():
    op.drop_table("transactions")
