import os
import time
import random
import heapq
from dataclasses import dataclass, field
from collections import defaultdict
from threading import Thread, Lock, Semaphore

N_FILA_LOCAL = 5         
N_ESTUDANTES = 5         
TOTAL_TRABALHOS = 30      

PRIORIDADE = {
    "professor": 0,
    "pos_graduacao": 1,
    "graduacao": 2
}

@dataclass(order=True)
class Trabalho:
    prioridade: int
    id: int = field(compare=False)
    tipo: str = field(compare=False)
    nome: str = field(compare=False)

    def __repr__(self):
        return f"Trabalho({self.id}, {self.tipo}, '{self.nome}')"

class FilaPrioridade:
    def __init__(self):
        self._heap = []
        
    def push(self, trabalho: Trabalho):
        heapq.heappush(self._heap, trabalho)
        
    def pop(self) -> Trabalho:
        return heapq.heappop(self._heap)
        
    def __len__(self):
        return len(self._heap)
        
    def esta_vazia(self) -> bool:
        return len(self._heap) == 0

fila_local = FilaPrioridade()
servidor_central = FilaPrioridade()

mutex = Lock()                            
sem_reabastecer = Semaphore(0)             
sem_fila_pronta = Semaphore(0)             

fim_dos_trabalhos = False

estatisticas = {
    "total_impressoes": 0,
    "reabastecimentos": 0,
    "impressoes_por_estudante": defaultdict(int)
}
stats_lock = Lock()

LOG_FILE = "impressao_log.txt"
log_lock = Lock()  

def log(mensagem: str):
    """Registra no arquivo de log e exibe no console com proteção de Lock."""
    timestamp = time.strftime("%H:%M:%S")
    linha = f"[{timestamp}] {mensagem}"
    print(linha)
   
    with log_lock:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(linha + "\n")

def gerar_trabalhos_iniciais():
    """Alimenta o servidor central com trabalhos aleatórios."""
    tipos = ["professor", "pos_graduacao", "graduacao"]
    for i in range(TOTAL_TRABALHOS):
        tipo = random.choice(tipos)
        nome = f"Projeto_{i+1}_{tipo[:4]}"
        trabalho = Trabalho(prioridade=PRIORIDADE[tipo], id=i+1, tipo=tipo, nome=nome)
        servidor_central.push(trabalho)
    log(f"Servidor central inicializado com {TOTAL_TRABALHOS} trabalhos.")

def reabastecer_fila():
    """Transfere itens do servidor para a fila local."""
    quantidade = 0
    while len(fila_local) < N_FILA_LOCAL and not servidor_central.esta_vazia():
        trabalho = servidor_central.pop()
        fila_local.push(trabalho)
        quantidade += 1
    return quantidade

def thread_servidor_central():
    global fim_dos_trabalhos
    log("Servidor central ativado e aguardando chamados...")
    
    while True:
        sem_reabastecer.acquire()  
        
        with mutex:
            if servidor_central.esta_vazia():
                fim_dos_trabalhos = True
                log("Servidor central: Todos os trabalhos foram processados. Encerrando.")
                
                for _ in range(N_ESTUDANTES):
                    sem_fila_pronta.release()
                break
            
            qtd = reabastecer_fila()
            with stats_lock:
                estatisticas["reabastecimentos"] += 1
            
            log(f"Servidor central: Fila reabastecida com {qtd} arquivos. (Restam {len(servidor_central)} no servidor)")

            sem_fila_pronta.release()

def thread_estudante(id_estudante: int):
    nome = f"Estudante-{id_estudante}"
    log(f"{nome}: Entrou no laboratório.")
    
    while True:
        mutex.acquire()  
        
        while fila_local.esta_vazia():
            if fim_dos_trabalhos:
                mutex.release()
                log(f"{nome}: Saiu do laboratório (Trabalhos encerrados).")
                return
            
            log(f"{nome}: Viu a fila vazia! Acionando o servidor central...")
            sem_reabastecer.release() 
            
            mutex.release()         
            sem_fila_pronta.acquire()  
            mutex.acquire()            
        
        trabalho = fila_local.pop()
        
        if not fila_local.esta_vazia():
            sem_fila_pronta.release()
            
        mutex.release() 
        
        tipo_formatado = trabalho.tipo.replace("_", " ").title()
        log(f"{nome}: Iniciou a impressão de {trabalho.nome} ({tipo_formatado})")
        
        time.sleep(random.uniform(0.1, 0.3))  
        
        log(f"{nome}: Finalizou a impressão de {trabalho.nome}")
        

        with stats_lock:
            estatisticas["total_impressoes"] += 1
            estatisticas["impressoes_por_estudante"][nome] += 1
def main():

    if os.path.exists(LOG_FILE):
        os.remove(LOG_FILE)
        
    log("="*60)
    log("Inicio da simulação!")
    log("="*60)
    
    gerar_trabalhos_iniciais()
    
    with mutex:
        reabastecer_fila()
        log(f"Fila local inicializada com {len(fila_local)} trabalhos.")
    
    threads = []
    
    t_servidor = Thread(target=thread_servidor_central)
    t_servidor.start()
    threads.append(t_servidor)
    
    for i in range(1, N_ESTUDANTES + 1):
        t = Thread(target=thread_estudante, args=(i,))
        t.start()
        threads.append(t)

    for t in threads:
        t.join()

    log("")
    log("="*60)
    log("Relatorio final!")
    log("="*60)
    log(f"Total de impressões realizadas: {estatisticas['total_impressoes']}")
    log(f"Quantidade de reabastecimentos realizados: {estatisticas['reabastecimentos']}")
    
    if estatisticas["impressoes_por_estudante"]:
        log("")
        log("Impressões por cada estudante:")
        for est, qtd in sorted(estatisticas["impressoes_por_estudante"].items()):
            log(f"  {est}: {qtd} arquivos impressos")
            
        mais_produtivo = max(estatisticas["impressoes_por_estudante"].items(), key=lambda x: x[1])
        log("")
        log(f"Estudante mais produtivo: {mais_produtivo[0]} ({mais_produtivo[1]} impressões)")
        log("="*60)
    print(f"\n[INFO] Simulação concluída. O arquivo de log foi salvo com sucesso em: '{LOG_FILE}'")

if __name__ == "__main__":
    main()