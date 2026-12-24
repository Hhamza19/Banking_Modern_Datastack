import argparse
import os
import random
import time
from decimal import Decimal, ROUND_DOWN
from pathlib import Path

import pyodbc
from dotenv import load_dotenv
from faker import Faker


load_dotenv(Path(__file__).resolve().parent / ".env")

NUM_CUSTOMERS = 10
ACCOUNTS_PER_CUSTOMER = 2
NUM_TRANSACTIONS = 50
MAX_TXN_AMOUNT = 1000.00
CURRENCY = "USD"

INITIAL_BALANCE_MIN = Decimal("10.00")
INITIAL_BALANCE_MAX = Decimal("1000.00")

DEFAULT_LOOP = True
SLEEP_SECONDS = 2

fake = Faker()


def random_money(min_val: Decimal, max_val: Decimal) -> Decimal:
    value = Decimal(str(random.uniform(float(min_val), float(max_val))))
    return value.quantize(Decimal("0.01"), rounding=ROUND_DOWN)


def odbc_value(value: str) -> str:
    return "{" + value.replace("}", "}}") + "}"


def connect_sql_server() -> pyodbc.Connection:
    driver = os.getenv("MSSQL_DRIVER", "ODBC Driver 18 for SQL Server")
    server = os.getenv("MSSQL_SERVER", os.getenv("MSSQL_HOST", "localhost"))
    port = os.getenv("MSSQL_PORT", "").strip()
    database = os.getenv("MSSQL_DATABASE", "Banking")
    auth = os.getenv("MSSQL_AUTH", "sql").strip().lower()
    encrypt = os.getenv("MSSQL_ENCRYPT", "yes")
    trust_certificate = os.getenv("MSSQL_TRUST_SERVER_CERTIFICATE", "yes")

    server_address = f"{server},{port}" if port else server
    connection_parts = [
        f"DRIVER={odbc_value(driver)}",
        f"SERVER={odbc_value(server_address)}",
        f"DATABASE={odbc_value(database)}",
        f"Encrypt={encrypt}",
        f"TrustServerCertificate={trust_certificate}",
        "Connection Timeout=30",
    ]

    if auth in ("windows", "integrated"):
        connection_parts.append("Trusted_Connection=yes")
    elif auth in ("sql", "sql_server"):
        password = os.getenv("MSSQL_SA_PASSWORD")
        if not password:
            raise ValueError("MSSQL_SA_PASSWORD must be set for SQL Server authentication.")
        user = os.getenv("MSSQL_USER", "sa")
        connection_parts.extend(
            (f"UID={odbc_value(user)}", f"PWD={odbc_value(password)}")
        )
    else:
        raise ValueError("MSSQL_AUTH must be 'windows' or 'sql'.")

    connection_string = ";".join(connection_parts)
    return pyodbc.connect(connection_string, autocommit=True)


def run_iteration(cursor: pyodbc.Cursor) -> None:
    customer_ids = []
    for _ in range(NUM_CUSTOMERS):
        cursor.execute(
            """
            INSERT INTO dbo.customers (first_name, last_name, email)
            OUTPUT INSERTED.id
            VALUES (?, ?, ?)
            """,
            (fake.first_name(), fake.last_name(), fake.unique.email()),
        )
        customer_ids.append(cursor.fetchone()[0])

    account_ids = []
    for customer_id in customer_ids:
        for _ in range(ACCOUNTS_PER_CUSTOMER):
            cursor.execute(
                """
                INSERT INTO dbo.accounts (customer_id, account_type, balance, currency)
                OUTPUT INSERTED.id
                VALUES (?, ?, ?, ?)
                """,
                (
                    customer_id,
                    random.choice(("SAVINGS", "CHECKING")),
                    random_money(INITIAL_BALANCE_MIN, INITIAL_BALANCE_MAX),
                    CURRENCY,
                ),
            )
            account_ids.append(cursor.fetchone()[0])

    transaction_types = ("DEPOSIT", "WITHDRAWAL", "TRANSFER")
    for _ in range(NUM_TRANSACTIONS):
        account_id = random.choice(account_ids)
        transaction_type = random.choice(transaction_types)
        amount = round(random.uniform(1, MAX_TXN_AMOUNT), 2)
        related_account_id = None
        if transaction_type == "TRANSFER" and len(account_ids) > 1:
            related_account_id = random.choice(
                [candidate for candidate in account_ids if candidate != account_id]
            )

        cursor.execute(
            """
            INSERT INTO dbo.transactions
                (account_id, txn_type, amount, related_account_id, status)
            VALUES (?, ?, ?, ?, 'COMPLETED')
            """,
            (account_id, transaction_type, amount, related_account_id),
        )

    print(
        f"Generated {len(customer_ids)} customers, {len(account_ids)} accounts, "
        f"{NUM_TRANSACTIONS} transactions."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate sample banking data in SQL Server.")
    parser.add_argument("--once", action="store_true", help="Run one generation batch and exit.")
    args = parser.parse_args()
    loop = DEFAULT_LOOP and not args.once

    connection = connect_sql_server()
    try:
        cursor = connection.cursor()
        try:
            iteration = 0
            while True:
                iteration += 1
                print(f"\n--- Iteration {iteration} started ---")
                run_iteration(cursor)
                print(f"--- Iteration {iteration} finished ---")
                if not loop:
                    break
                time.sleep(SLEEP_SECONDS)
        finally:
            cursor.close()
    except KeyboardInterrupt:
        print("\nInterrupted by user. Exiting gracefully...")
    finally:
        connection.close()


if __name__ == "__main__":
    main()
