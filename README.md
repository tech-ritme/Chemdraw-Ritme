# ChemDraw Desktop MCP bridge for Dust

Ce dépôt fournit un bridge réseau entre Dust et un serveur MCP ChemDraw exécuté sur une machine Windows qui possède ChemDraw Desktop.

## Architecture

```text
Dust
  -> HTTPS/MCP sur Railway
  -> gateway FastAPI
  -> WebSocket sortant du Windows Cloud Desktop
  -> serveur MCP local cdxml-toolkit
  -> ChemDraw Desktop via COM
```

Le bridge Railway ne manipule jamais ChemDraw directement. Le processus qui parle à ChemDraw doit tourner dans le Windows Cloud Desktop, avec ChemDraw installé, activé et accessible dans une session interactive.

## Déploiement Railway

1. Pousser ce dépôt sur GitHub.
2. Créer un service Railway depuis le dépôt.
3. Définir les variables suivantes :

- `DUST_MCP_BEARER_TOKEN` : token que Dust utilisera pour appeler le MCP public.
- `RUNNER_TOKEN` : token partagé entre Railway et le runner Windows.

4. Déployer le service.
5. Ajouter dans Dust l'URL :

```text
https://<domaine-railway>/mcp
```

avec le Bearer token `DUST_MCP_BEARER_TOKEN`.

## Préparer le Windows Cloud Desktop

Le runner Windows doit être installé sur la même machine que ChemDraw.

Installer le runtime ChemDraw MCP qui fournit le serveur Streamable HTTP :

```powershell
# Exemple, selon la méthode d'installation retenue pour chemdraw-skill
pip install "cdxml-toolkit[http]"
```

Puis définir :

```powershell
$env:RAILWAY_GATEWAY_URL = "https://<domaine-railway>"
$env:RUNNER_TOKEN = "le-même-token-que-dans-Railway"
$env:LOCAL_MCP_API_KEY = "une-cle-locale-longue"
```

Lancer :

```powershell
.\windows\start-runner.ps1
```

Le script démarre le serveur MCP local sur `127.0.0.1:8029`, puis le runner ouvre une connexion WebSocket sortante vers Railway. Aucun port entrant n'est nécessaire sur le Windows Cloud Desktop.

## Sécurité

- Ne jamais exposer directement le port local ChemDraw.
- Utiliser deux secrets différents : `DUST_MCP_BEARER_TOKEN` et `RUNNER_TOKEN`.
- Utiliser un compte Windows dédié si possible.
- Restreindre les outils disponibles dans Dust aux outils ChemDraw nécessaires.
- Commencer par des opérations de lecture et d'export avant d'autoriser les modifications.

## Limites de cette première version

- Un seul Windows runner actif est supporté par défaut.
- Le bridge relaie les requêtes MCP et les flux HTTP, mais ne réimplémente pas les outils ChemDraw.
- Le runtime ChemDraw, ChemDraw Desktop et leur licence doivent être installés séparément.
- Il faut conserver une session Windows interactive ouverte pour les fonctions qui pilotent la fenêtre ChemDraw.
