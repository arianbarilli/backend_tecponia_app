import paho.mqtt.client as mqtt
import os
import json
import firebase_admin
from firebase_admin import credentials, firestore
from dotenv import load_dotenv
import time
import logging
import threading
from urllib.parse import urlparse
from datetime import datetime, timezone, timedelta

logging.basicConfig(level=logging.INFO, format='[%(levelname)s] %(message)s')

load_dotenv() 
FIREBASE_KEY_PATH = "firebase-credentials.json" 

try:
    if not os.path.exists(FIREBASE_KEY_PATH):
        logging.error(f"Erro: Ficheiro de credenciais '{FIREBASE_KEY_PATH}' não encontrado.")
        exit(1)
        
    cred = credentials.Certificate(FIREBASE_KEY_PATH)
    if not firebase_admin._apps: 
        firebase_admin.initialize_app(cred)
        
    db = firestore.client()
    logging.info("Conectado ao Firestore.")
except Exception as e:
    logging.error(f"Erro ao inicializar o Firebase: {e}")
    exit(1)

MQTT_TOPIC = "sensores_tecponia" 
LIMITES = {
    'temperatura': {'min': 20.0, 'max': 30.0},
}

TEMPO_LIMITE_OFFLINE_MIN = 45
INTERVALO_VERIFICACAO_OFFLINE_SEG = 300
ULTIMA_MENSAGEM_RECEBIDA = {}
ULTIMA_MENSAGEM_LOCK = threading.Lock()

def criar_notificacao(db_client, titulo, descricao, tipo='alerta', nome_sistema=None):
    try:
        logging.info(f"Gerando notificação: {titulo}")
        
        titulo_final = titulo
        if nome_sistema:
            titulo_final = f"{nome_sistema}: {titulo}"

        notificacoes_ref = db_client.collection('notificacoes')
        notificacoes_ref.document().set({
            'titulo': titulo_final,
            'descricao': descricao,
            'tipo': tipo,
            'data': firestore.SERVER_TIMESTAMP,
            'lida': False
        })
    except Exception as e:
        logging.error(f"Erro ao criar notificação: {e}")

def verificar_e_notificar_tempo_real(db_client, novos, antigos, nome_sistema):
    
    bp_nova = novos.get('bombaPrincipal', 0)
    br_nova = novos.get('bombaReserva', 0)
    nivel_novo = novos.get('nivelAgua', 1)
    temp_nova = novos.get('temperatura', 0.0)

    bp_antiga = antigos.get('bombaPrincipal', 0) 
    br_antiga = antigos.get('bombaReserva', 0)
    nivel_antigo = antigos.get('nivelAgua', 1)
    temp_antiga = antigos.get('temperatura', 0.0)

    if bp_nova == 0 and br_nova == 0:
        if bp_antiga == 1 or br_antiga == 1:
            criar_notificacao(db_client, "Falha Crítica", "As duas bombas estão desligadas.", tipo='erro', nome_sistema=nome_sistema)
            
    elif bp_nova == 1 and br_nova == 1:
        if bp_antiga == 0 or br_antiga == 0:
            criar_notificacao(db_client, "Problema nas Bombas", "As duas bombas estão ligadas.", tipo='erro', nome_sistema=nome_sistema)

    if bp_nova == 0 and bp_antiga == 1:
        if br_nova == 1: 
             criar_notificacao(db_client, "Falha na Bomba Principal", "A bomba principal foi desligada.", tipo='erro', nome_sistema=nome_sistema)

    if br_nova == 1 and br_antiga == 0:
         if bp_nova == 0:
            criar_notificacao(db_client, "Bomba Reserva Ativada", "A bomba reserva foi ligada automaticamente.", tipo='sucesso', nome_sistema=nome_sistema)

    if nivel_novo == 0 and nivel_antigo == 1:
        criar_notificacao(db_client, "Alerta no Nível da Água", "O nível da água está baixo.", tipo='alerta', nome_sistema=nome_sistema)

    lim_temp = LIMITES['temperatura']
    if temp_nova > lim_temp['max'] and temp_antiga <= lim_temp['max']:
        criar_notificacao(db_client, "Alerta de Temperatura Alta", f"Temperatura em {temp_nova:.1f}°C.", tipo='alerta', nome_sistema=nome_sistema)
    elif temp_nova < lim_temp['min'] and temp_antiga >= lim_temp['min']:
        criar_notificacao(db_client, "Alerta de Temperatura Baixa", f"Temperatura em {temp_nova:.1f}°C.", tipo='alerta', nome_sistema=nome_sistema)

def processar_mensagem(body_str):
    try:
        logging.info(f"Mensagem MQTT recebida: {body_str}")
        
        dados_novos = json.loads(body_str)
        
        sistema_id = dados_novos.get('sistemaId') or dados_novos.get('sistemas')
        
        if not sistema_id:
            logging.warning("Mensagem recebida sem 'sistemaId'. Descartando.")
            return

        with ULTIMA_MENSAGEM_LOCK:
            ULTIMA_MENSAGEM_RECEBIDA[sistema_id] = datetime.now(timezone.utc)

        sistema_ref = db.collection('sistemas').document(sistema_id)
        doc = sistema_ref.get()
        
        if not doc.exists:
            logging.warning(f"Sistema com ID '{sistema_id}' não encontrado no Firestore. Descartando.")
            return
            
        dados_antigos = doc.to_dict()
        batch = db.batch()
        agora = firestore.SERVER_TIMESTAMP

        nivel_agua_int = dados_novos.get('nivelAgua', 1) 
        bomba_principal_int = dados_novos.get('bombaPrincipal', 0)
        bomba_reserva_int = dados_novos.get('bombaReserva', 0)

        update_data = {
            'temperatura': dados_novos.get('temperatura', dados_antigos.get('temperatura', 0.0)),
            
            'nivelAgua': nivel_agua_int, 
            'bombaPrincipal': bomba_principal_int,
            'bombaReserva': bomba_reserva_int,
            
            'ultimaAtualizacao': agora,
            'notificacaoOfflineEnviada': False
        }
        
        batch.update(sistema_ref, update_data)

        hist_temp_ref = sistema_ref.collection('historico_temperatura').document()
        batch.set(hist_temp_ref, {'data': agora, 'valor': update_data['temperatura']})
        
        hist_nivel_ref = sistema_ref.collection('historico_nivel_agua').document()
        batch.set(hist_nivel_ref, {'data': agora, 'valor': nivel_agua_int })
        
        verificar_e_notificar_tempo_real(db, update_data, dados_antigos, nome_sistema=dados_antigos.get('nome', "Sistema"))
        
        batch.commit()
        logging.info(f"Dados do sistema '{sistema_id}' atualizados com sucesso.")

    except json.JSONDecodeError:
        logging.error(f"Erro: Mensagem recebida não é um JSON válido: {body_str}")
    except Exception as e:
        logging.error(f"Erro inesperado ao processar mensagem: {e}")
        logging.exception("Detalhes da Exceção:")

def verificar_sistemas_offline(db_client):
    while True:
        time.sleep(INTERVALO_VERIFICACAO_OFFLINE_SEG)
        logging.info("Verificando sistemas ativos...")
        
        agora = datetime.now(timezone.utc)
        limite_offline = agora - timedelta(minutes=TEMPO_LIMITE_OFFLINE_MIN)
        
        with ULTIMA_MENSAGEM_LOCK:
            sistemas_a_verificar = list(ULTIMA_MENSAGEM_RECEBIDA.items())

        for sistema_id, ultima_vez_visto in sistemas_a_verificar:
            try:
                if ultima_vez_visto < limite_offline:
                    
                    sistema_ref = db_client.collection('sistemas').document(sistema_id)
                    doc = sistema_ref.get()
                    
                    if not doc.exists:
                        continue
                        
                    sistema = doc.to_dict()
                    notificacao_enviada = sistema.get('notificacaoOfflineEnviada', False)
                    
                    if not notificacao_enviada:
                        nome_sistema = sistema.get('nome', "Sistema")
                        logging.warning(f"Sistema '{nome_sistema}' (ID: {sistema_id}) está offline. Enviando notificação.")
                        
                        descricao = f"Última leitura há mais de {TEMPO_LIMITE_OFFLINE_MIN} minutos atrás."
                        criar_notificacao(db_client, "Offline", descricao, tipo='offline', nome_sistema=nome_sistema)
                        
                        sistema_ref.update({'notificacaoOfflineEnviada': True})
                        
            except Exception as e:
                logging.error(f"Erro ao verificar o sistema {sistema_id}: {e}")

def on_connect(client, userdata, flags, rc, properties=None):
    if rc == 0:
        logging.info(f"Conectado ao Broker MQTT! Subscrevendo no tópico: {MQTT_TOPIC}")
        client.subscribe(MQTT_TOPIC)
        logging.info("Aguardando mensagem...")
    else:
        logging.error(f"Falha ao conectar ao MQTT, código: {rc}")

def on_message(client, userdata, msg):
    processar_mensagem(msg.payload.decode('utf-8'))

def main(): 
    logging.info("Lendo as configurações de ambiente do ficheiro .env...")
    MQTT_SERVER = os.environ.get('MQTT_SERVER')
    MQTT_PORT_STR = os.environ.get('MQTT_PORT', '8883')
    MQTT_USER = os.environ.get('MQTT_USER')
    
    amqp_url = os.environ.get('CLOUDAMQP_URL')
    
    if not all([MQTT_SERVER, MQTT_PORT_STR, MQTT_USER, amqp_url]):
        logging.error("Erro: Uma ou mais variáveis de ambiente (MQTT_SERVER, MQTT_PORT, MQTT_USER, CLOUDAMQP_URL) não estão definidas no .env.")
        return
        
    try:
        MQTT_PORT = int(MQTT_PORT_STR)
        
        url_parts = urlparse(amqp_url)
        MQTT_PASS = url_parts.password 
        
        if not MQTT_PASS:
             logging.error("Erro: Não foi possível extrair a senha da CLOUDAMQP_URL.")
             return

        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        client.username_pw_set(MQTT_USER, MQTT_PASS) 
        client.on_connect = on_connect
        client.on_message = on_message
        client.tls_set(tls_version=mqtt.ssl.PROTOCOL_TLS)

        logging.info("Iniciando rastreamento de atividade dos sistemas...")
        with ULTIMA_MENSAGEM_LOCK:
            sistemas_ref = db.collection('sistemas')
            for doc in sistemas_ref.stream():
                ULTIMA_MENSAGEM_RECEBIDA[doc.id] = datetime.now(timezone.utc)
                logging.info(f"Monitorando sistema: {doc.id}")

        logging.info(f"Conectando ao servidor MQTT em {MQTT_SERVER}:{MQTT_PORT}...")
        client.connect(MQTT_SERVER, MQTT_PORT, 60)

        offline_checker = threading.Thread(target=verificar_sistemas_offline, args=(db,), daemon=True)
        offline_checker.start()

        client.loop_forever()

    except Exception as e:
        logging.error(f"Erro inesperado no main (MQTT): {e}")
    except KeyboardInterrupt:
        logging.info("Consumidor interrompido manualmente.")
        client.disconnect()

if __name__ == '__main__':
    main()
