# ==============================================================================
# 🚀 SERVIDOR BACKEND UNIFICADO Y RESILIENTE (SEMANAS 1 A 10 DE EVOLUCIÓN)
# ==============================================================================
# Este archivo unifica de forma progresiva toda la arquitectura del curso:
# - Semanas 1-3: Rutas de negocio esenciales (Catálogo, Inventario, Ordenes)
# - Semanas 4-5: Manejo de estado persistente y simulación controlada de fallos (Mocks)
# - Semanas 6-7: Capa de Seguridad Estricta con Autenticación JWT y expiración activa
# - Semanas 8-9: Soporte para Circuit Breaker (Lanzamiento correcto de errores 503 vs 401)
# - Semana 10: Servidor de Sincronización en Tiempo Real mediante WebSockets
# ==============================================================================

import asyncio
import json
import base64
import hmac
import hashlib
import time
from typing import List, Dict
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Depends, Header, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="E-Commerce Corporativo Resiliente API", version="2.0.0")

# Permitir conexiones desde cualquier origen (Esencial para despliegue en la nube)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ------------------------------------------------------------------------------
# 🛠️ ESTADO COMPARTIDO Y SIMULACIÓN DE FALLOS (Semanas 1-5)
# ------------------------------------------------------------------------------
SECRET_KEY = "LLAVE_ULTRA_SECRETA_SISTEMAS_DISTRIBUIDOS"

# Datos Maestros del Inventario y Catálogo
db_inventario = {
    "PROD-001": {"nombre": "Laptop Gamer Pro", "precio": 1250.00, "stock": 15},
    "PROD-002": {"nombre": "Teclado Mecánico RGB", "precio": 85.50, "stock": 42},
    "PROD-003": {"nombre": "Monitor Curvo 4K", "precio": 340.00, "stock": 8},
}

# Variable de control para simular degradación de red / caídas de servidor (Semanas 4-5 y 8)
servidor_caido = False

# ------------------------------------------------------------------------------
# 🔑 CAPA DE SEGURIDAD JWT MANUAL SEGURA (Semanas 6-7)
# ------------------------------------------------------------------------------
class LoginRequest(BaseModel):
    username: str
    password: str

class ProductoNuevo(BaseModel):
    sku: str
    nombre: str
    precio: float
    stock: int

def base64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode('utf-8').replace('=', '')

def base64url_decode(data: str) -> bytes:
    rem = len(data) % 4
    if rem > 0:
        data += '=' * (4 - rem)
    return base64.urlsafe_b64decode(data.encode('utf-8'))

def generar_jwt(username: str, exp_seconds: int = 60) -> str:
    """Genera un token JWT estructurado manualmente (INV-B3)"""
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "sub": username,
        "exp": int(time.time()) + exp_seconds,
        "iss": "ecomarket_auth_server"
    }
    
    header_b64 = base64url_encode(json.dumps(header).encode('utf-8'))
    payload_b64 = base64url_encode(json.dumps(payload).encode('utf-8'))
    
    firma_base = f"{header_b64}.{payload_b64}".encode('utf-8')
    firma = hmac.new(SECRET_KEY.encode('utf-8'), firma_base, hashlib.sha256).digest()
    firma_b64 = base64url_encode(firma)
    
    return f"{header_b64}.{payload_b64}.{firma_b64}"

def validar_jwt(token: str) -> str:
    """Valida la firma y tiempo de expiración del token (Evita Hard Gate)"""
    try:
        partes = token.split('.')
        if len(partes) != 3:
            raise HTTPException(status_code=401, detail="Formato de token inválido")
            
        header_b64, payload_b64, firma_b64 = partes
        
        # Verificar firma
        firma_base = f"{header_b64}.{payload_b64}".encode('utf-8')
        firma_esperada = hmac.new(SECRET_KEY.encode('utf-8'), firma_base, hashlib.sha256).digest()
        if not hmac.compare_digest(base64url_encode(firma_esperada), firma_b64):
            raise HTTPException(status_code=401, detail="Firma de token no coincide")
            
        # Verificar expiración
        payload = json.loads(base64url_decode(payload_b64).decode('utf-8'))
        if time.time() > payload.get("exp", 0):
            raise HTTPException(status_code=401, detail="El token ha expirado. Requiere refresh singleton.")
            
        return payload.get("sub")
    except Exception as e:
        if isinstance(e, HTTPException): raise e
        raise HTTPException(status_code=401, detail="Token corrupto o malformado")

def obtener_usuario_actual(authorization: str = Header(None)) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Falta encabezado de autorización o formato inválido")
    token = authorization.split(" ")[1]
    return validar_jwt(token)

# ------------------------------------------------------------------------------
# 📡 MANEJADOR DE CONEXIONES EN TIEMPO REAL (WebSockets - Semana 10)
# ------------------------------------------------------------------------------
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        await self.broadcast({
            "tipo": "SISTEMA", 
            "mensaje": f"Nuevo cliente web sincronizado. Conexiones activas: {len(self.active_connections)}"
        })

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, data: dict):
        for connection in self.active_connections:
            try:
                await connection.send_text(json.dumps(data))
            except Exception:
                pass # Manejo silencioso de desconexiones huérfanas

ws_manager = ConnectionManager()

# ------------------------------------------------------------------------------
# 🛣️ CONTROLADORES Y RUTAS DE LA API (Semanas 1-10 Integradas)
# ------------------------------------------------------------------------------

@app.post("/api/login")
def login(req: LoginRequest):
    """Ruta de autenticación que genera el JWT (Semana 6)"""
    if req.username == "admin" and req.password == "1234":
        # Generamos un token con una duración corta de 45 segundos para probar refrescos rápidos
        token = generar_jwt(req.username, exp_seconds=45)
        return {"access_token": token, "token_type": "bearer"}
    raise HTTPException(status_code=400, detail="Credenciales incorrectas")

@app.get("/api/catalogo")
def obtener_catalogo():
    """Ruta pública: Catálogo comercial disponible sin token"""
    # Lógica de Resiliencia (Semana 8-9): Si el servidor está simulando caída, lanzamos 503
    if servidor_caido:
        raise HTTPException(status_code=503, detail="Service Unavailable - Infraestructura saturada")
    return {"productos": [{"sku": k, **v} for k, v in db_inventario.items()]}

@app.get("/api/inventario")
def obtener_inventario(usuario: str = Depends(obtener_usuario_actual)):
    """Ruta protegida por JWT (Semana 6) y sujeta a Circuit Breaker (Semana 8)"""
    if servidor_caido:
        raise HTTPException(status_code=503, detail="Service Unavailable - Backend degradado")
    return {"inventario_realtime": db_inventario, "consultado_por": usuario}

@app.post("/api/comprar/{sku}")
async def procesar_compra(sku: str, usuario: str = Depends(obtener_usuario_actual)):
    """Procesa transacciones reduciendo stock, auto-elimina si llega a 0 y notifica"""
    if servidor_caido:
        raise HTTPException(status_code=503, detail="Service Unavailable")
        
    if sku not in db_inventario:
        raise HTTPException(status_code=404, detail="Producto no encontrado")
        
    producto = db_inventario[sku]
    if producto["stock"] <= 0:
        raise HTTPException(status_code=400, detail="Stock insuficiente para la transacción")
        
    # Reducción de inventario
    producto["stock"] -= 1
    
    # Validamos si se agotó por completo
    se_agoto = producto["stock"] <= 0
    
    # Preparamos el evento de WebSockets
    evento = {
        "tipo": "COMPRA",
        "sku": sku,
        "nombre": producto["nombre"],
        "nuevo_stock": producto["stock"],
        "usuario": usuario,
        "mensaje": f"🛍️ ¡{producto['nombre']} se ha agotado! Retirado del catálogo global." if se_agoto 
                   else f"🛍️ ¡Compra exitosa! {producto['nombre']} ahora tiene {producto['stock']} unidades."
    }
    
    # CRÍTICO: Si llegó a cero, lo auto-eliminamos del estado del servidor
    if se_agoto:
        del db_inventario[sku]
    
    await ws_manager.broadcast(evento)
    
    return {
        "status": "success", 
        "producto_actualizado": None if se_agoto else producto,
        "eliminado": se_agoto
    }

# ------------------------------------------------------------------------------
# 🕹️ PANEL DE CONTROL DE FALLOS (Para interactuar desde los botones)
# ------------------------------------------------------------------------------

@app.post("/api/productos")
async def crear_producto(prod: ProductoNuevo, usuario: str = Depends(obtener_usuario_actual)):
    # 1. Validamos que el SKU no exista ya en TU diccionario
    if prod.sku in db_inventario:
        raise HTTPException(status_code=400, detail="Ese SKU ya existe en el sistema.")
    
    # 2. Guardamos en TU base de datos (db_inventario)
    db_inventario[prod.sku] = {
        "nombre": prod.nombre,
        "precio": prod.precio,
        "stock": prod.stock
    }
    
    # 3. Avisamos por TU administrador de WebSockets (ws_manager)
    evento = {
        "tipo": "SISTEMA",
        "mensaje": f"✨ ¡Nuevo producto agregado por el admin: {prod.nombre}!"
    }
    await ws_manager.broadcast(evento)
    
    return {"status": "success", "message": "Producto creado"}

@app.post("/api/simulador/inyectar-fallo")
async def inyectar_fallo():
    global servidor_caido
    servidor_caido = True
    await ws_manager.broadcast({"tipo": "ALERTA_INFRA", "mensaje": "⚠️ ALERTA: Servidor simulando caída crítica (HTTP 503 activo)."})
    return {"estado_servidor": "DEGRADADO_HTTP_503"}

@app.post("/api/simulador/restaurar")
async def restaurar_servidor():
    global servidor_caido
    servidor_caido = False
    await ws_manager.broadcast({"tipo": "ALERTA_INFRA", "mensaje": "✅ INFRAESTRUCTURA NORMALIZADA: Servidor operativo."})
    return {"estado_servidor": "SALUDABLE"}

# ------------------------------------------------------------------------------
# 🔌 ENDPOINT PRINCIPAL WEBSOCKET (Semana 10)
# ------------------------------------------------------------------------------
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await ws_manager.connect(websocket)
    try:
        while True:
            # Mantener viva la conexión escuchando pings de control
            data = await websocket.receive_text()
            # Si el cliente manda un ping, respondemos pong
            if data == "ping":
                await websocket.send_text(json.dumps({"tipo": "PONG"}))
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)