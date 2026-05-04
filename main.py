import os
import time
import requests
import pandas as pd
from google.cloud import storage
from datetime import datetime

# ==============================
# Configurações Iniciais
# ==============================
BUCKET_NOME = os.getenv("BUCKET_NOME", "dados_alagoinhas_bronze")
ROOT_PATH = os.getenv("ROOT_PATH", "financas")
MUNICIPIO_IBGE = os.getenv("MUNICIPIO_IBGE", "2900702") # Alagoinhas
ANO_VIGENTE = int(os.getenv("ANO_VIGENTE", str(datetime.now().year)))

# Ajustado conforme a documentação oficial (no_anexo)
NO_ANEXO = os.getenv("NO_ANEXO", "RREO-Anexo 01") 

# URL exata da documentação
API_URL = "https://apidatalake.tesouro.gov.br/ords/siconfi/tt/rreo"

# ==============================
# Função de Extração (RREO Bimestral)
# ==============================
def fetch_rreo_bimestre(ano, bimestre):
    print(f"  > Buscando RREO (Ano: {ano} | Bimestre: {bimestre} | Anexo: {NO_ANEXO})...")
    
    # Parâmetros exatos da documentação do SICONFI
    params = {
        "id_ente": MUNICIPIO_IBGE,
        "an_exercicio": ano,
        "nr_periodo": bimestre,
        "co_tipo_demonstrativo": "RREO",
        "no_anexo": NO_ANEXO,
        "co_esfera": "M" # M = Municípios
    }

    try:
        response = requests.get(API_URL, params=params, timeout=60)
        
        # O SICONFI costuma retornar 200 com array vazio ou 404 se não houver dado
        if response.status_code == 404:
            print(f"⚠️ Dados do bimestre {bimestre} ainda não publicados pelo município.")
            return pd.DataFrame()

        response.raise_for_status()
        
        # A documentação diz que a resposta vem em JSON padrão com a chave 'items'
        data = response.json().get("items", [])
        return pd.DataFrame(data) if data else pd.DataFrame()

    except requests.exceptions.RequestException as e:
        print(f"❌ Erro de conexão no bimestre {bimestre}: {e}")
        return pd.DataFrame()

# ==============================
# Pipeline Principal
# ==============================
def main():
    print(f"🚀 Iniciando Pipeline RREO - Exercício {ANO_VIGENTE}")

    if not BUCKET_NOME:
        raise ValueError("ERRO: BUCKET_NOME não definido nas variáveis de ambiente.")

    storage_client = storage.Client()
    bucket = storage_client.bucket(BUCKET_NOME)

    # O RREO possui 6 bimestres
    for bimestre in range(1, 7):
        df = fetch_rreo_bimestre(ANO_VIGENTE, bimestre)

        if not df.empty:
            csv_name = f"rreo_{MUNICIPIO_IBGE}_b{bimestre}.csv"
            local_path = f"/tmp/{csv_name}"
            
            # Salva localmente
            df.to_csv(local_path, index=False)

            # Particionamento Hive para BigQuery: ano=YYYY/bimestre=X
            blob_path = f"{ROOT_PATH}/bronze/siconfi/rreo/ano={ANO_VIGENTE}/bimestre={bimestre}/{csv_name}"

            blob = bucket.blob(blob_path)
            blob.upload_from_filename(local_path)

            print(f"✅ Sucesso: Arquivo salvo em gs://{BUCKET_NOME}/{blob_path}")
            os.remove(local_path)
        else:
            print(f"ℹ️ Nenhum dado para salvar no bimestre {bimestre}.")
        
        # Regra da API: limite de 1 requisição por segundo
        time.sleep(1.5) 

if __name__ == "__main__":
    main()