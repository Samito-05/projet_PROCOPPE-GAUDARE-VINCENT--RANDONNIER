# Le dîner des philosophes en microservices

Projet CY Tech ING2 (systèmes distribués). Le code est dans [`diner/`](diner/).

## Lancer

Prérequis : Java 21.

```bash
./run-local.sh [MODE] [N]     # défaut : TOKEN, 5 philosophes
```

Tableau de bord : http://localhost:8090

Modes : `NONE`, `SUPERVISED_NAIVE`, `SUPERVISED_LOCKED`, `TOKEN`, `ZOOKEEPER`
(ce dernier demande un ZooKeeper : `docker run --rm -p 2181:2181 zookeeper:3.9`).

Avec Docker : `cd diner && MODE=TOKEN docker compose up --build`

## Tests

```bash
cd diner && ./mvnw verify
```
