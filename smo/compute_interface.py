from flask import Flask, request, jsonify
import requests
import base64
import os
import logging


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(funcName)s - %(message)s'
)

log = logging.getLogger(__name__)

def get_maestro_token(keycloak_client_secret, keycloak_username, keycloak_password, keycloak_token_url):
    headers = {
        "Content-Type": "application/x-www-form-urlencoded"
    }
    data = {
        "client_id": "tmf-api",
        "client_secret": keycloak_client_secret,
        "grant_type": "password",
        "username": keycloak_username,
        "password": keycloak_password
    }
    response = requests.post(keycloak_token_url,headers=headers, data=data)
    if response.status_code == 200:
        return response.json().get("access_token")
    else:
        raise Exception(f"Failed to authenticate to Maestro Keycloak: {response.text}")
    
    
#Deploy services via Maestro
def trigger_maestro_deployment(maestro_api_url, token, input_intent):
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}"
    }
    #config_path = os.path.join(os.path.dirname(__file__), "..", "config", "so.json")
    config_path = os.path.join(os.path.dirname(__file__), "..", "config", "so-split-2-new.json")
    with open(config_path, "r") as f:
        payload = f.read()

    response = requests.post(
        maestro_api_url,
        headers=headers,
        data=payload
    )

    return response

