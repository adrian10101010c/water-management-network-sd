from cryptography.fernet import Fernet, InvalidToken

def generar_clave_simetrica():
    return Fernet.generate_key().decode('utf-8')

def cifrar_mensaje(textoSinCifrar: str, claveBase64: str):
    fernet = Fernet(claveBase64.encode('utf-8'))
    return fernet.encrypt(textoSinCifrar.encode('utf-8')).decode('utf-8')

def descifrar_mensaje(textoCifrado: str, claveBase64: str):
    try:
        fernet = Fernet(claveBase64.encode('utf-8'))
        return fernet.decrypt(textoCifrado.encode('utf-8')).decode('utf-8')
    except (InvalidToken, Exception):
        return None