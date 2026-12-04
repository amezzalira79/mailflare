# Mailflare no Coolify (Oracle ARM64, Email Routing + Resend)

Guia curto para rodar o Mailflare como um container no Coolify, recebendo e-mail pelo Cloudflare Email Routing (Worker de relay) e enviando pelo Resend. Não há porta 25 nem cliente IMAP/SMTP: só o webmail.

Visão geral: o e-mail chega ao Cloudflare, o Worker de relay faz um `POST` assinado em `https://mail.seudominio.com/api/inbound`, e o servidor grava o e-mail em disco antes de responder. Veja [Docker](deploy-docker.md) para as variáveis e o comportamento em reinícios.

## 1. Imagem

O arquivo `docker-compose.coolify.yml` usa `ghcr.io/amezzalira79/mailflare:<tag>`. A imagem é `linux/amd64` e `linux/arm64` e é publicada pelo workflow `Docker image` do fork. Dispare-o em **Actions → Docker image → Run workflow**, escolhendo a branch. Fora da branch padrão ele gera as tags `<versão>` (de `package.json`) e `sha-<commit curto>`; a tag `latest` só sai a partir da `main`. Depois de publicado, deixe o pacote público em **Package settings**, ou faça `docker login ghcr.io` no servidor.

## 2. Passo a passo no Coolify

1. **New resource → Docker Compose (Empty)** e cole o conteúdo de `docker-compose.coolify.yml`.
2. Em **Environment variables**, preencha:

   | Variável | Valor |
   | --- | --- |
   | `MAILFLARE_IMAGE_TAG` | `sha-abc1234` (fixe um commit) ou `latest` |
   | `APP_URL` | `https://mail.seudominio.com` |
   | `INBOUND_WEBHOOK_SECRET` | texto aleatório longo (`openssl rand -hex 32`); o mesmo valor vai no Worker |
   | `RESEND_API_KEY` | chave do Resend |
   | `SHUTDOWN_TIMEOUT_SECONDS` | opcional, padrão `8` |

   `TRUST_PROXY=1`, `SMTP_INBOUND_PORT=0` e `INBOUND_REQUIRE_SIGNED_HEADERS=1` já vêm no arquivo.
3. No serviço `mailflare`, defina o domínio como `https://mail.seudominio.com:3000` (o `:3000` diz ao Traefik qual porta usar). O Coolify emite o certificado.
4. Não há `ports:`: nada fica exposto fora do Traefik. Confirme que a porta 25 não está publicada.
5. Faça o deploy e veja os logs. A saúde usa `/api/setup/status`.
6. `stop_grace_period` está em 15 s e o limite de memória em 1 GiB. Se aumentar `SHUTDOWN_TIMEOUT_SECONDS`, aumente também o `stop_grace_period`.

## 3. Criar o admin antes do DNS

A página `/setup` cria a conta de administrador e fica aberta até alguém concluí-la. Crie o admin assim que o container subir, **antes** de apontar o DNS do webmail (`mail.seudominio.com`) para a VPS e antes de divulgar a URL. Se for preciso testar antes, use o domínio temporário do Coolify e só depois publique o DNS final. Em seguida adicione o domínio na tela de Domínios.

**Não marque "pular DNS"** ao adicionar o domínio. Um domínio assim fica `pending`, sem roteamento. Com este ramo o servidor recusa o e-mail com falha temporária (SMTP 451, HTTP 503 no `/api/inbound`) em vez de aceitar e descartar; o remetente tenta de novo por alguns dias e depois recebe um aviso de falha. Sem credenciais do Cloudflare no container, o Mailflare já mostra os registros para criar à mão e deixa o domínio ativo sem esse passo.

## 4. DNS (no Cloudflare)

| Registro | Onde | Notas |
| --- | --- | --- |
| MX | domínio raiz | os três MX do Email Routing (`route1/2/3.mx.cloudflare.net`), criados ao ativar o Email Routing |
| SPF (TXT) | domínio raiz | **um só** registro por nome. Mescle os remetentes, por exemplo `v=spf1 include:_spf.mx.cloudflare.net include:amazonses.com ~all`. Dois registros `v=spf1` no mesmo nome invalidam o SPF. O Resend costuma pôr o SPF em um subdomínio (`send`); copie o que a tela do Resend mostrar |
| DKIM (TXT/CNAME) | os que o Resend indicar (`resend._domainkey`) | publique exatamente como mostrado e clique em verificar no Resend |
| DMARC (TXT) | `_dmarc` | `v=DMARC1; p=none; rua=mailto:...`. Use `p=none` durante os testes e só endureça depois de ver os relatórios |
| A/AAAA | `mail` | IP da VPS (ou o que o Coolify indicar) para o webmail |

## 5. Worker de relay

No diretório `deploy/cloudflare-email-relay`:

```bash
npm install
npx wrangler secret put MAILFLARE_URL
npx wrangler secret put INBOUND_WEBHOOK_SECRET
npm run deploy
```

- `MAILFLARE_URL`: `https://mail.seudominio.com`, sem barra no fim.
- `INBOUND_WEBHOOK_SECRET`: exatamente o mesmo valor do Coolify.
- No Cloudflare, em **Email Routing → Routing rules**, mande o catch-all (ou os endereços desejados) para o Worker `mailflare-email-relay`.

Se o servidor estiver fora do ar ou responder com erro, o Worker falha de propósito e o Cloudflare devolve uma falha temporária; o remetente reenvia depois.

## 6. Reinício e e-mail em quarentena

O e-mail aceito fica em `/data/blobs/inbound/` e é processado de novo a cada início, então reiniciar não perde mensagens. Um arquivo que falha em três inícios vai para `/data/blobs/inbound-failed/`, com um `.json` ao lado (chave, tentativas, último erro e data). Para inspecionar no Coolify, abra o terminal do container ou use SSH na VPS:

```bash
docker exec -it <container> sh
ls /data/blobs/inbound-failed
cat /data/blobs/inbound-failed/<nome>.eml.json
```

Os logs têm linhas `[inbound-recovery]`. Para reprocessar depois de corrigir a causa, mova o `.eml` e o `.eml.meta.json` de volta para `/data/blobs/inbound/` e reinicie (passo a passo em [Docker](deploy-docker.md#quarantined-mail)). A quarentena nunca é apagada sozinha.

Ainda se perdem a cada reinício: e-mail agendado e desfazer envio pendentes, tentativas de webhook aguardando e os resultados de SPF/DKIM de uma mensagem recuperada.

## 7. Backup fora da VPS

Todos os dados (banco SQLite, e-mails brutos, anexos e backups internos) estão no volume `mailflare-data`. O backup diário do app grava no **mesmo** volume, então ele não protege contra a perda da VPS. Copie o volume para fora:

- Use **Backups** do Coolify (volume ou S3) para um bucket em outro provedor, ou
- agende na VPS uma cópia com `restic`/`rclone` do diretório do volume (`docker volume inspect mailflare_mailflare-data`) para um armazenamento externo.

Teste a restauração em outra máquina ao menos uma vez. A chave do Resend e o `INBOUND_WEBHOOK_SECRET` ficam nas variáveis do Coolify, não no volume: guarde-os em um gerenciador de senhas.
