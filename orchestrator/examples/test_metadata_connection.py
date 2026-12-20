
from core.metadata_store import MetadataStore


if __name__ == "__main__":
    store = MetadataStore()

    try:
        version = store.test_connection()
        print("PostgreSQL connection successful!")
        print("Server:", version)

    except Exception as error:
        print("PostgreSQL connection failed:")
        print(error)
