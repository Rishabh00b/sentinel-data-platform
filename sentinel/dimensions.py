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
    db.execute("INSERT INTO customers VALUES (?) ON CONFLICT(id) DO NOTHING",(customer,))
    db.execute("INSERT INTO accounts VALUES (?,?) ON CONFLICT(id) DO NOTHING",(event.account,customer))
    if event.merchant:
        category = ("retail","travel","food","services")[int(event.merchant[1:]) % 4]
        db.execute("INSERT INTO merchants VALUES (?,?) ON CONFLICT(id) DO NOTHING",(event.merchant,category))
    if event.device:
        db.execute("INSERT INTO devices VALUES (?,?) ON CONFLICT(id) DO NOTHING",(event.device,event.account))
    db.execute("""INSERT INTO payment_entities VALUES (?,?,?,?)
                  ON CONFLICT(transaction_id) DO NOTHING""",
               (str(event.id),event.account,event.merchant,event.device))
