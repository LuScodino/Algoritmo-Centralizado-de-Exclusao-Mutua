import socket
import threading
from datetime import datetime
from collections import Counter

HOST = "0.0.0.0"
PORT = 5000

F = 32            # tamanho fixo das mensagens
SEP = "|"

# Tipos de mensagem
TYPE_REQUEST = 1
TYPE_GRANT = 2
TYPE_RELEASE = 3

lock = threading.Lock()
request_queue = []           # fila de PIDs que pediram RC
current_in_cs = None         # PID ques esta na regiao critica
times_served = Counter()     # quantas vezes cada PID entrou na RC
client_sockets = {}          # pid -> socket
running = True               # flag para encerrar servidor

LOG_FILE = "coordenador.log"



# funçoes de mensagens

def make_message(msg_type: int, pid: int) -> bytes:
    """
    Monta mensagem de tamanho fixo F:
    tipo|pid|
    """
    base = f"{msg_type}{SEP}{pid}{SEP}"
    msg = base.ljust(F, "0")
    return msg.encode("utf-8")


def parse_message(raw: bytes):
    """
    Faz o parse de uma mensagem de tamanho F.
    Retorna (tipo:int, pid:int)
    """
    s = raw.decode("utf-8")
    s = s.rstrip("0")  
    parts = s.split(SEP)
    msg_type = int(parts[0])
    pid = int(parts[1])
    return msg_type, pid


def recv_all(conn: socket.socket, n: int) -> bytes:
    """
    Garante que vamos ler exatamente n bytes
    (ou menos, se a conexão fechar).
    """
    data = b""
    while len(data) < n:
        chunk = conn.recv(n - len(data))
        if not chunk:
            break
        data += chunk
    return data



def log_event(direction: str, msg_type: int, pid: int):
    """
    direction: 'RECV' ou 'SEND'
    """
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")
    linha = f"{now} {direction} tipo={msg_type} pid={pid}\n"
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(linha)



# Logica do coordenador
def send_grant(pid: int):
    global current_in_cs
    if pid not in client_sockets:
        return

    conn = client_sockets[pid]
    msg = make_message(TYPE_GRANT, pid)
    try:
        conn.sendall(msg)
        log_event("SEND", TYPE_GRANT, pid)
        current_in_cs = pid
    except OSError:
        # conexao podendo ter sido fechada
        pass


def handle_message(msg_type: int, pid: int):
    """
    Executa o algoritmo de exclusão mútua centralizado.
    Deve ser chamado sempre segurando o lock!
    """
    global current_in_cs

    if msg_type == TYPE_REQUEST:
        # adiciona pid a fila
        if pid not in request_queue:
            request_queue.append(pid)

        # se ninguem ta na RC ele atende o primeiro da fila
        if current_in_cs is None and request_queue and request_queue[0] == pid:
            send_grant(pid)

    elif msg_type == TYPE_RELEASE:
        # processo saiu da RC
        if current_in_cs == pid:
            current_in_cs = None
            if request_queue and request_queue[0] == pid:
                request_queue.pop(0)

            times_served[pid] += 1

            # se ainda tem gente na fila, vai para o proximo
            if request_queue:
                next_pid = request_queue[0]
                send_grant(next_pid)



# thread por cliente
def client_thread(conn: socket.socket, addr):
    """
    Recebe a primeira mensagem com o PID,
    registra o socket, e depois fica ouvindo.
    """
    try:
        # primeira mensagem do processo tem que ser um REQUEST
        # descobrir o PID
        raw = recv_all(conn, F)
        if not raw:
            conn.close()
            return

        msg_type, pid = parse_message(raw)
        log_event("RECV", msg_type, pid)

        with lock:
            client_sockets[pid] = conn
            handle_message(msg_type, pid)

        while running:
            raw = recv_all(conn, F)
            if not raw:
                break
            msg_type, pid2 = parse_message(raw)
            log_event("RECV", msg_type, pid2)

            with lock:
                handle_message(msg_type, pid2)

    except Exception as e:
        print(f"Erro na thread do cliente {addr}: {e}")
    finally:
        conn.close()
        with lock:
            # remove PID da fila e estruturas se precisar
            pids_to_remove = [p for p, s in client_sockets.items() if s is conn]
            for p in pids_to_remove:
                del client_sockets[p]
                if p in request_queue:
                    request_queue.remove(p)
                if p == current_in_cs:
                    # libera RC se o processo cair
                    handle_message(TYPE_RELEASE, p)



#thread de aceitar conexões
def accept_thread(server_sock: socket.socket):
    while running:
        try:
            conn, addr = server_sock.accept()
            print(f"[COORD] Nova conexão de {addr}")
            t = threading.Thread(target=client_thread, args=(conn, addr), daemon=True)
            t.start()
        except OSError:
            # socket fechado
            break


# thread da interface que aparece no terminal

def terminal_thread():
    global running
    print("\nComandos disponíveis:")
    print("1 = mostrar fila de pedidos")
    print("2 = mostrar contagem de entradas na RC")
    print("3 = sair do coordenador")

    while True:
        cmd = input("\nDigite um comando (1, 2 ou 3): ").strip()

        if cmd == "1":
            with lock:
                print("\nFila de pedidos:", list(request_queue))
                print("Processo na RC:", current_in_cs)

        elif cmd == "2":
            with lock:
                print("\nNúmero de vezes que cada processo entrou na RC:")
                for pid, qtd in sorted(times_served.items()):
                    print(f"PID {pid}: {qtd} vez(es)")

        elif cmd == "3":
            print("Encerrando coordenador...")
            running = False
            break

        else:
            print("Comando inválido! Digite apenas 1, 2 ou 3.")



def main():
    print(f"Iniciando coordenador em {HOST}:{PORT}")
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((HOST, PORT))
    server_sock.listen()

    t_accept = threading.Thread(target=accept_thread, args=(server_sock,), daemon=True)
    t_accept.start()

    t_terminal = threading.Thread(target=terminal_thread, daemon=False)
    t_terminal.start()

    # espera o terminal mandar sair
    t_terminal.join()
    server_sock.close()
    print("Coordenador finalizado.")


if __name__ == "__main__":
    main()
