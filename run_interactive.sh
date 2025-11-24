#!/bin/bash

#################################################################
# CONFIGURAÇÃO
#################################################################
NUM_CHUNKSERVERS=3
CHUNKSERVER_START_PORT=7001
MASTER_ADDR=":3000"

# Cores para o terminal
GREEN='\033[0;32m'
CYAN='\033[0;36m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

echo -e "${GREEN}=== GFS INTERACTIVE SHELL ===${NC}"

# --- 1. Compilação ---
echo -e "${YELLOW}Compilando binários...${NC}"
mkdir -p build
go build -o build/master ./cmd/master
go build -o build/chunkserver ./cmd/chunkserver
go build -o build/client ./cmd/client

if [ $? -ne 0 ]; then
    echo -e "${RED}Erro na compilação.${NC}"
    exit 1
fi

# --- 2. Infraestrutura (Master + ChunkServers) ---
# Lança terminais separados para os servidores
CMD_STRING="gnome-terminal --window --title=\"GFS INFRASTRUCTURE\""

# Aba do Master
CMD_STRING+=" --tab --title=\"MASTER\" -e \"bash -c './build/master; exec bash'\""

# Abas dos ChunkServers
for (( i=1; i<=$NUM_CHUNKSERVERS; i++ )); do
    PORT=$((CHUNKSERVER_START_PORT + i - 1))
    # Pequeno delay para garantir que o Master suba antes
    CMD_STRING+=" --tab --title=\"CHUNK $PORT\" -e \"bash -c 'sleep 1; ./build/chunkserver $PORT $MASTER_ADDR; exec bash'\""
done

echo -e "${YELLOW}Iniciando infraestrutura em outra janela...${NC}"
eval $CMD_STRING

# --- 3. Loop Interativo do Cliente ---
sleep 2 # Espera servidores subirem

echo -e "\n${GREEN}Infraestrutura pronta!${NC}"
echo "Você agora está no controle do Cliente."
echo "---------------------------------------------------"
echo -e "Comandos disponíveis:"
echo -e "  ${CYAN}put${NC} <arquivo_local> <caminho_remoto>  : Enviar arquivo"
echo -e "  ${CYAN}get${NC} <caminho_remoto> <arquivo_local>  : Baixar arquivo"
echo -e "  ${CYAN}ls${NC}                                   : Listar arquivos locais"
echo -e "  ${CYAN}exit${NC}                                 : Sair"
echo "---------------------------------------------------"

CLIENT_BIN="./build/client"

while true; do
    # Lê o comando do usuário (flag -e habilita autocomplete de arquivos locais)
    read -e -p "$(echo -e $GREEN"GFS-Client > "$NC)" cmd arg1 arg2

    case $cmd in
        put)
            if [ -z "$arg1" ] || [ -z "$arg2" ]; then
                echo -e "${RED}Uso: put <local> <remoto>${NC}"
            else
                # Executa o binário do cliente
                $CLIENT_BIN put "$arg1" "$arg2"
            fi
            ;;
        get)
            if [ -z "$arg1" ] || [ -z "$arg2" ]; then
                echo -e "${RED}Uso: get <remoto> <local>${NC}"
            else
                # Executa o binário do cliente
                $CLIENT_BIN get "$arg1" "$arg2"
            fi
            ;;
        ls)
            ls --color=auto
            ;;
        exit|quit)
            echo "Encerrando cliente..."
            break
            ;;
        "")
            # Ignora enter vazio
            ;;
        *)
            echo -e "Comando desconhecido. Use: ${CYAN}put${NC}, ${CYAN}get${NC}, ${CYAN}ls${NC}, ${CYAN}exit${NC}"
            ;;
    esac
done
```

### Como usar este script

1.  Salve o arquivo como `run_interactive.sh`.
2.  Dê permissão de execução: `chmod +x run_interactive.sh`.
3.  Execute: `./run_interactive.sh`.

Uma nova janela se abrirá com o Master e os Chunkservers. No terminal onde você rodou o script, você verá algo assim:

```text
GFS-Client > put meu_video.mp4 /videos/ferias.mp4
[LOGS DE UPLOAD...]

GFS-Client > get /videos/ferias.mp4 baixado.mp4
[LOGS DE DOWNLOAD...]