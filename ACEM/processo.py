import socket
import sys
import time
from datetime import datetime


F = 32
SEP = "|"

TYPE_REQUEST = 1
TYPE_GRANT = 2
TYPE_RELEASE = 3

RESULT_FILE = "resultado.txt"


def make_message(msg_type: int, pid: int) -> bytes:
    base = f"{msg_type}{SEP}{pid}{SEP}"
    msg = base.ljust(F, "0")
    return msg.encode("utf-8")


def parse_message(raw: bytes):
    s = raw.decode("utf-8")
    s = s.rstrip("0")
    parts = s.split(SEP)
    msg_type = int(parts[0])
    pid = int(parts[1])
    return msg_type, pid


def recv_all(conn: socket.socket, n: int) -> bytes:
    data = b""
    while len(data) < n:
        chunk = conn.recv(n - len(data))
        if not chunk:
            break
        data += chunk
    return data


def regiao_critica(pid: int):
    """
    Região crítica: escreve no arquivo resultado.txt
    PID timestamp_com_milisegundos
    """
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")
    linha = f"{pid} {now}\n"
    with open(RESULT_FILE, "a", encoding="utf-8") as f:
        f.write(linha)


def main():
    if len(sys.argv) != 6:
        print("Uso: python processo.py <pid> <repeticoes> <sleep_seg> <host> <porta>")
        sys.exit(1)

    pid = int(sys.argv[1])
    repeticoes = int(sys.argv[2])
    sleep_seg = float(sys.argv[3])
    host = sys.argv[4]
    porta = int(sys.argv[5])

    # conecta ao coordenador
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.connect((host, porta))
    print(f"[PROC {pid}] Conectado ao coordenador em {host}:{porta}")

    try:
        for i in range(repeticoes):
            # Envia REQUEST
            msg_req = make_message(TYPE_REQUEST, pid)
            s.sendall(msg_req)
            print(f"[PROC {pid}] REQUEST enviado ({i+1}/{repeticoes})")

            # Espera GRANT
            while True:
                raw = recv_all(s, F)
                if not raw:
                    raise RuntimeError("Conexão fechada pelo coordenador")
                msg_type, pid_recv = parse_message(raw)
                if msg_type == TYPE_GRANT and pid_recv == pid:
                    print(f"[PROC {pid}] GRANT recebido")
                    break
                else:
                    print(f"[PROC {pid}] Mensagem inesperada: tipo={msg_type}, pid={pid_recv}")

            # Região critica
            regiao_critica(pid)
            print(f"[PROC {pid}] Região crítica executada")

            time.sleep(sleep_seg)

            # Envia RELEASE
            msg_rel = make_message(TYPE_RELEASE, pid)
            s.sendall(msg_rel)
            print(f"[PROC {pid}] RELEASE enviado")

        print(f"[PROC {pid}] Finalizado.")
    finally:
        s.close()


if __name__ == "__main__":
    main()
