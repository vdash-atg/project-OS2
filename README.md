# Trattoria: Sistemi Operativi II

Client multi-thread in C che coordina il personale di una trattoria simulata da un server.
Progetto del corso di Sistemi Operativi II, Università di Verona, a.a. 2025/2026.

## Il progetto
Il server, fornito dal docente e non incluso nel repository, simula sala, cucina e cassa
di una trattoria in cui arrivano famiglie di clienti. Il client assegna al personale i ruoli
di cameriere, cuoco e cassiere e li cambia durante la simulazione in base allo stato del
locale e alla stanchezza di ciascuno.

Client e server comunicano solo tramite IPC System V (code di messaggi, memoria condivisa,
semafori); i thread del client si sincronizzano con mutex e variabili di condizione Pthreads.

Il client supporta due strategie:
- **profit**: massimizza il guadagno della trattoria;
- **reputation**: massimizza il punteggio di reputazione.

In entrambe nessun membro del personale deve arrivare a una stanchezza elevata.

## Struttura
    sorgenti/       progetto CMake del client
      src/          trattoria_client.c
      include/      interfaccia IPC fornita dal docente
    relazione/      relazione di progetto

## Compilazione
Richiede Linux, CMake 3.16 o successivo e un compilatore C11.

    cmake -S sorgenti -B build -DCMAKE_C_FLAGS="-Wall -Wextra"
    cmake --build build

## Esecuzione
Con il server in esecuzione:

    ./build/trattoria_client --strategy profit
    ./build/trattoria_client --strategy reputation

Opzioni aggiuntive:
- `--verbose` (client): stampa un output più dettagliato, con il piano di assegnazione dei ruoli;
- `--verify` (server): avvia la modalità di verifica, che valuta entrambe le strategie su molte istanze e ignora la strategia indicata dal client.
