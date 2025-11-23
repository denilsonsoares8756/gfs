#!/bin/bash

#################################################################
# CONFIGURAÇÃO DO TESTE
#################################################################

# Quantos servidores de chunk?
NUM_CHUNKSERVERS=3

# Porta inicial para os chunkservers (ex: 7001, 7002, 7003...)
CHUNKSERVER_START_PORT=7001

# Endereço do Master (baseado nos seus arquivos)
MASTER_ADDR=":3000"

# Prefixo dos diretórios dos clientes
CLIENT_DIR_PREFIX="client"

#################################################################
# SCRIPT DE EXECUÇÃO
#################################################################

# Cores
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

echo -e "${GREEN}Iniciando Teste de Estresse do GFS...${NC}"

# --- 1. Verificações Iniciais ---
if [ ! -d "cmd/master" ]; then
    echo -e "${RED}Erro: Execute este script na pasta raiz do projeto (ex: ~/Documentos/gfs).${NC}"
    echo "Não encontrei o diretório 'cmd/master'."
    exit 1
fi

# Encontra os diretórios dos clientes
CLIENT_DIRS=$(find . -maxdepth 1 -type d -name "${CLIENT_DIR_PREFIX}*" | sort)
if [ -z "$CLIENT_DIRS" ]; then
    echo -e "${RED}Erro: Nenhum diretório de cliente encontrado.${NC}"
    echo "Crie pelo menos um diretório (ex: 'client1') com as subpastas 'arquivos' e 'downloads'."
    exit 1
fi
echo -e "${GREEN}Clientes detectados:${NC}"
echo -e "${YELLOW}$CLIENT_DIRS${NC}"

# --- 2. Compilação ---
echo -e "${YELLOW}Compilando binários...${NC}"
mkdir -p build
go build -o build/master ./cmd/master
go build -o build/chunkserver ./cmd/chunkserver
go build -o build/client ./cmd/client
if [ $? -ne 0 ]; then
    echo -e "${RED}Erro na compilação. Abortando.${NC}"
    exit 1
fi
echo -e "${GREEN}Binários compilados em ./build/${NC}"

# --- 3. Preparação dos Scripts dos Clientes ---
# Cria scripts temporários para cada cliente para evitar problemas com aspas no gnome-terminal
SCRIPT_DIR="build/client_scripts"
mkdir -p $SCRIPT_DIR
echo -e "${YELLOW}Preparando scripts para cada cliente em '$SCRIPT_DIR'...${NC}"

CLIENT_SLEEP_BASE=$((2 + NUM_CHUNKSERVERS + 2)) # Sleep do master + N chunks + 2s
i=1

for CLIENT_DIR in $CLIENT_DIRS; do
    CLIENT_NAME=$(basename $CLIENT_DIR)
    ARQUIVOS_DIR="$CLIENT_DIR/arquivos"
    DOWNLOADS_DIR="$CLIENT_DIR/downloads"
    HISTORICO_FILE="$CLIENT_DIR/historico_de_upload_download.txt"
    SCRIPT_FILE_PATH="$SCRIPT_DIR/run_${CLIENT_NAME}.sh"
    
    # Garante que as pastas e o arquivo de histórico existam
    mkdir -p "$ARQUIVOS_DIR" "$DOWNLOADS_DIR"
    # Limpa o histórico anterior
    > "$HISTORICO_FILE"

    SLEEP_TIME=$((CLIENT_SLEEP_BASE + i))

    # Cria o script bash que o terminal do cliente executará
    cat <<EOF > "$SCRIPT_FILE_PATH"
#!/bin/bash
# Script auto-gerado para $CLIENT_NAME

# Caminhos Absolutos para garantir que funcione
BASE_DIR=\$(pwd)
HISTORICO_FILE_ABS="\$BASE_DIR/$HISTORICO_FILE"
ARQUIVOS_DIR_ABS="\$BASE_DIR/$ARQUIVOS_DIR"
DOWNLOADS_DIR_ABS="\$BASE_DIR/$DOWNLOADS_DIR"
CLIENT_BIN="\$BASE_DIR/build/client"

echo "=== INICIANDO CLIENTE: $CLIENT_NAME ==="
sleep $SLEEP_TIME
echo "--- [$(date +%T)] Iniciando Uploads ---" | tee -a "\$HISTORICO_FILE_ABS"

# ===================================================================
# SEÇÃO DE UPLOAD
# ===================================================================
find "\$ARQUIVOS_DIR_ABS" -type f | while IFS= read -r FILE_PATH; do
    FILE_NAME=\$(basename "\$FILE_PATH")
    REMOTE_PATH="/$CLIENT_NAME/\$FILE_NAME"
    LOG_MSG="[$(date +%T)] UPLOAD: \$FILE_PATH -> \$REMOTE_PATH"
    
    echo "\$LOG_MSG" | tee -a "\$HISTORICO_FILE_ABS"
    "\$CLIENT_BIN" put "\$FILE_PATH" "\$REMOTE_PATH"
done
# ===================================================================

echo "--- [$(date +%T)] Pausando 5s antes do Download ---" | tee -a "\$HISTORICO_FILE_ABS"
sleep 5

# ===================================================================
# SEÇÃO DE DOWNLOAD
# =S=================================================================

echo "--- [$(date +%T)] Iniciando Downloads ---" | tee -a "\$HISTORICO_FILE_ABS"

# Loop de Download (Igual ao loop de upload)
find "\$ARQUIVOS_DIR_ABS" -type f | while IFS= read -r FILE_PATH; do
    FILE_NAME=\$(basename "\$FILE_PATH")
    REMOTE_PATH="/$CLIENT_NAME/\$FILE_NAME" # O caminho remoto que foi usado no upload
    LOCAL_DOWNLOAD_PATH="\$DOWNLOADS_DIR_ABS/\$FILE_NAME" # Onde salvar o arquivo baixado
    
    LOG_MSG="[$(date +%T)] DOWNLOAD: \$REMOTE_PATH -> \$LOCAL_DOWNLOAD_PATH"
    
    echo "\$LOG_MSG" | tee -a "\$HISTORICO_FILE_ABS"
    "\$CLIENT_BIN" get "\$REMOTE_PATH" "\$LOCAL_DOWNLOAD_PATH"
done
# ===================================================================

echo "[$(date +%T)] === $CLIENT_NAME: Tarefas Concluídas ===" | tee -a "\$HISTORICO_FILE_ABS"
# Mantém o terminal aberto
exec bash
EOF

    chmod +x "$SCRIPT_FILE_PATH"
    i=$((i + 1))
done


# --- 4. Montagem do Comando do Terminal ---
CMD_STRING="gnome-terminal"

# Aba 1: Master
MASTER_SLEEP=2
CMD_STRING+=" --tab --title=\"MASTER\" -e \"bash -c 'echo \\\"=== MASTER ($MASTER_ADDR) ===\\\"; ./build/master; exec bash'\""

# Abas N: Chunkservers
echo "Preparando $NUM_CHUNKSERVERS Chunkservers..."
for (( i=1; i<=$NUM_CHUNKSERVERS; i++ )); do
    PORT=$((CHUNKSERVER_START_PORT + i - 1))
    SLEEP_TIME=$((MASTER_SLEEP + i))
    CMD_STRING+=" --tab --title=\"CHUNK $PORT\" -e \"bash -c 'echo \\\"=== CHUNKSERVER (:$PORT) ===\\\"; sleep $SLEEP_TIME; ./build/chunkserver $PORT $MASTER_ADDR; exec bash'\""
done

# Abas N: Clientes (PUT e GET)
echo "Preparando abas para ${#CLIENT_DIRS[@]} clientes..."
for CLIENT_DIR in $CLIENT_DIRS; do
    CLIENT_NAME=$(basename $CLIENT_DIR)
    SCRIPT_FILE_PATH="$SCRIPT_DIR/run_${CLIENT_NAME}.sh"
    
    # Adiciona a aba do cliente, que executa seu script de tarefas
    CMD_STRING+=" --tab --title=\"$CLIENT_NAME\" -e \"bash -c './$SCRIPT_FILE_PATH'\""
done


# --- 5. Execução ---
echo -e "${GREEN}LANÇANDO TERMINAIS!${NC}"
eval $CMD_STRING

echo -e "\n${GREEN}Teste iniciado!${NC}"
echo "Para limpar os scripts temporários:"
echo -e "${YELLOW}rm -rf $SCRIPT_DIR${NC}"