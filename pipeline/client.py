"""
pipeline/client.py — Client OpenAI centralise.
Un seul endroit pour gerer la connexion OpenAI.
"""

import os
from typing import Optional

_client = None
_model_default = None


def get_openai_client():
    """Retourne le client OpenAI (singleton). None si pas de cle."""
    global _client
    if _client is not None:
        return _client
    try:
        from openai import OpenAI
    except ImportError:
        return None
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    if not api_key:
        return None
    _client = OpenAI(api_key=api_key)
    return _client


MODELE = "gpt-6-luna"
# Retires de l'API OpenAI le 14 janvier 2027 : une variable d'environnement restee sur
# l'un de ces noms ne doit pas casser le robot, on prend le remplacant officiel.
RETIRES = ("gpt-4o", "gpt-4.1")


def modele_valide(nom) -> str:
    """Le nom demande, ou gpt-6-luna s'il est vide ou retire (gpt-4o, gpt-4o-mini, gpt-4.1...)."""
    nom = (nom or "").strip()
    return MODELE if not nom or nom.startswith(RETIRES) else nom


def reglages(model: str, max_tokens: int) -> dict:
    """Limite de jetons au format du modele. gpt-6 : effort de raisonnement `none`
    (son defaut, `medium`, est plus lent, plus cher et refuse temperature/top_p) et
    `max_completion_tokens`. Passe par extra_body : accepte par toute version du SDK."""
    if model.startswith("gpt-6"):
        return {"extra_body": {"reasoning_effort": "none", "max_completion_tokens": max_tokens}}
    return {"max_tokens": max_tokens}


def get_default_model() -> str:
    """Retourne le modele par defaut (configurable via env)."""
    return modele_valide(os.getenv("OPENAI_MODEL"))


def get_smart_model() -> str:
    """Retourne le modele pour llm_v3 (generation intelligente)."""
    return modele_valide(os.getenv("OPENAI_SMART_MODEL"))


def chat_completion(
    system_prompt: str,
    user_message: str,
    model: Optional[str] = None,
    max_tokens: int = 300,
    temperature: float = 0.85,
    top_p: float = 0.95,
) -> Optional[str]:
    """
    Appel centralise a l'API OpenAI chat completions.
    Retourne le texte genere ou None si erreur.
    """
    client = get_openai_client()
    if not client:
        return None

    use_model = modele_valide(model) if model else get_default_model()

    try:
        response = client.chat.completions.create(
            model=use_model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_message},
            ],
            temperature=temperature,
            top_p=top_p,
            **reglages(use_model, max_tokens),
        )
        return (response.choices[0].message.content or "").strip()
    except Exception as e:
        print(f"[PIPELINE ERROR] model={use_model} err={e}", flush=True)
        return None
