# ArquivoCheck

Utilitário Java 17 independente e somente de leitura para inspecionar os ficheiros
do líder e uma ou mais réplicas do arquivo.

```text
ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]
```

Compile e execute a partir desta pasta:

```bash
mvn test package
java -jar target/arquivo-check-1.0.0.jar ../tpf-lider /caminho/replica1 /caminho/replica2 [falhas.txt]
```

A pasta do líder deve conter `catalogo.txt`, `eventos-lider.txt`,
`registos.log` e, se existirem, `selados/*.bin`/`*.hdr`. Cada pasta de réplica
pode ser a pasta `dados-<id>` ou a pasta de trabalho que a contém. O ID é
obtido de `eventos-<id>.txt`, do nome `dados-<id>` ou, como último recurso, do
nome da pasta. Um ficheiro opcional de quota pode chamar-se `quota.txt` ou
`quotaBytes.txt` e conter um número de bytes ou `quota=<bytes>`.

`falhas.txt` contém uma entrada por linha no formato `<replica>;<instante>`,
com instante em milissegundos Unix. Linhas vazias e comentários começados por
`#` são ignorados.

O relatório apresenta **Durabilidade**, **Replicação final**, **Ocupação**,
**Reparações**, **Zero-knowledge** e **Integridade**. O catálogo guarda o estado
de durabilidade e as cópias atuais, mas não persiste `R`/`W_MIN` nem os tempos
de cada ACK; por isso, o utilitário não infere quóruns ou durabilidade histórica
a partir de um ficheiro de falhas. Também não interpreta uma ausência de eventos
de reparação como prova de que não houve reparações. Métricas que não podem ser
calculadas dos ficheiros disponíveis são explicitamente assinaladas.

As verificações de integridade calculam SHA-256 dos `.bin` e validam a estrutura
dos cabeçalhos. A análise de Zero-knowledge procura os campos descodificados de
`registos.log` nos ficheiros das réplicas e verifica a presença de ficheiros
sensíveis; é uma inspeção local, não uma prova criptográfica nem uma auditoria
do protocolo.
