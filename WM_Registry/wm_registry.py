import sys
import os
import secrets
from flask import Flask, request, jsonify
from WM_Central import database
app = Flask(__name__)

@app.route('/api/registry', methods=['POST', 'PUT'])
def registrar_ws():
    datos = request.get_json(silent=True)
    if not datos or 'ws_id' not in datos or 'location' not in datos:
        database.registrarAuditoria(actor="DESCONOCIDO", ip_address=request.remote_addr, event_type="REGISTRY_FAIL", description="Intento de registro con invalidez")
        return jsonify({"error": "Se requieren los campos 'ws_id' y 'location'"}), 400
    ws_id = datos['ws_id'].strip()
    location = datos['location'].strip()
    auth_token = secrets.token_hex(16)
    exito = database.altaRegistroEstacion(ws_id, location, auth_token)
    if exito:
        database.registrarAuditoria(actor=ws_id, ip_address=request.remote_addr, event_type="REGISTRY_SUCCESS", description=f"Estación {ws_id} dada de alta en '{location}' por HTTPS.")
        print(f"[REGISTRY] Estación {ws_id} registrada exitosamente en '{location}' con token emitido.")
        return jsonify({"status": "REGISTERED", "ws_id": ws_id, "location": location, "auth_token": auth_token, "msg": f"Estación {ws_id} registrada correctamente"}), 201
    else:
        return jsonify({"error": "Error interno al registrar"}), 500
