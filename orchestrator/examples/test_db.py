
import psycopg
import getpass

password = getpass.getpass("PostgreSQL password: ")

try:
    with psycopg.connect(
        host="127.0.0.1",
        port=5432,
        dbname="postgres",
        user="postgres",
        password=password
    ) as conn:

        rows = conn.execute("""
            SELECT
                datname,
                length(datname),
                encode(convert_to(datname, 'UTF8'), 'hex')
            FROM pg_database
            WHERE datname ILIKE '%orchestrator%'
        """).fetchall()

        print("DATABASES FOUND:")
        print(rows)

except Exception as error:
    print("ERROR:", error)
