"""Synthetic entities and their relationship to immutable payment records."""
DDL = (
    "CREATE TABLE IF NOT EXISTS customers (id TEXT PRIMARY KEY)",
    """CREATE TABLE IF NOT EXISTS accounts (
        id TEXT PRIMARY KEY, customer_id TEXT NOT NULL REFERENCES customers(id))""",
    """CREATE TABLE IF NOT EXISTS merchants (
        id TEXT PRIMARY KEY, category TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS devices (
        id TEXT PRIMARY KEY, account_id TEXT NOT NULL REFERENCES accounts(id))""",
    """CREATE TABLE IF NOT EXISTS payment_entities (
        transaction_id TEXT PRIMARY KEY REFERENCES transactions(id),
        account_id TEXT NOT NULL REFERENCES accounts(id),
        merchant_id TEXT REFERENCES merchants(id), device_id TEXT REFERENCES devices(id))""",
    "CREATE INDEX IF NOT EXISTS merchant_payments ON payment_entities(merchant_id,transaction_id)",
    "CREATE INDEX IF NOT EXISTS customer_accounts ON accounts(customer_id,id)",
)

def register(db, event):
    customer = f"C{(int(event.account[1:]) // 2)}"
    merchant = event.merchant
    category = ("retail","travel","food","services")[int(merchant[1:]) % 4] if merchant else None
    if getattr(db, "supports_dimension_cte", False):
        # Each scalar count establishes an execution dependency and always yields
        # a row, including when the dimension already exists.
        db.execute("""WITH new_customer AS (
            INSERT INTO customers VALUES (?) ON CONFLICT(id) DO NOTHING RETURNING id
        ), new_account AS (
            INSERT INTO accounts SELECT ?, ? FROM (SELECT count(*) FROM new_customer) AS preceding WHERE true
            ON CONFLICT(id) DO NOTHING RETURNING id
        ), new_merchant AS (
            INSERT INTO merchants SELECT ?, ? WHERE CAST(? AS TEXT) IS NOT NULL
            ON CONFLICT(id) DO NOTHING RETURNING id
        ), new_device AS (
            INSERT INTO devices SELECT ?, ? FROM (SELECT count(*) FROM new_account) AS preceding
            WHERE CAST(? AS TEXT) IS NOT NULL ON CONFLICT(id) DO NOTHING RETURNING id
        )
        INSERT INTO payment_entities
        SELECT ?, ?, ?, ? FROM (SELECT count(*) FROM new_device) AS devices
        CROSS JOIN (SELECT count(*) FROM new_merchant) AS merchants""",
        (customer,event.account,customer,merchant,category,merchant,event.device,event.account,
         event.device,str(event.id),event.account,merchant,event.device))
        return
    db.execute("INSERT INTO customers VALUES (?) ON CONFLICT(id) DO NOTHING",(customer,))
    db.execute("INSERT INTO accounts VALUES (?,?) ON CONFLICT(id) DO NOTHING",(event.account,customer))
    if merchant:
        db.execute("INSERT INTO merchants VALUES (?,?) ON CONFLICT(id) DO NOTHING",(merchant,category))
    if event.device:
        db.execute("INSERT INTO devices VALUES (?,?) ON CONFLICT(id) DO NOTHING",(event.device,event.account))
    db.execute("INSERT INTO payment_entities VALUES (?,?,?,?) ON CONFLICT(transaction_id) DO NOTHING",
               (str(event.id),event.account,merchant,event.device))
