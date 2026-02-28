import requests

SCHEMA_REGISTRY_URL = "http://localhost:8081"

def get_latest_schema(subject):
    response = requests.get(
        f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions/latest"
    )
    return response.json()

def check_compatibility(subject, new_schema):
    response = requests.post(
        f"{SCHEMA_REGISTRY_URL}/compatibility/subjects/{subject}/versions/latest",
        json={"schema": new_schema}
    )
    return response.json()