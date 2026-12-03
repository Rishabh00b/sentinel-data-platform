from alembic import op
import sqlalchemy as sa
revision = "002"
down_revision = "001"

def upgrade():
    op.create_table("reviews", sa.Column("id",sa.Text,primary_key=True),
                    sa.Column("transaction_id",sa.Text,sa.ForeignKey("transactions.id"),nullable=False),
                    sa.Column("decision",sa.Text,nullable=False),sa.Column("note",sa.Text,nullable=False),
                    sa.Column("recorded_at",sa.Text,nullable=False))
    op.create_index("review_timeline","reviews",["transaction_id","recorded_at","id"])

def downgrade():
    op.drop_table("reviews")
