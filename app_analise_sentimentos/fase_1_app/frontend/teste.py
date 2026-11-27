from collections.abc import Iterable


def process_data(data: Iterable[str | None]) -> list[str]:
    """Normalize non-empty text values and discard null or non-text values."""
    processed: list[str] = []

    for item in data:
        if not isinstance(item, str):
            continue

        normalized = item.strip().lower()
        if normalized:
            processed.append(normalized)

    return processed


# Melhorias realizadas:
# - Corrigido o uso de "i", que não estava definido no código original.
# - Corrigido o processamento incorreto de data_list[1] para processar o item atual.
# - Adicionada tipagem explícita para entrada e retorno da função.
# - Uso de Iterable para aceitar listas, tuplas, geradores e outros iteráveis.
# - Validação de strings com isinstance para descartar valores None e tipos inválidos.
# - Uso de strip() para remover espaços extras.
# - Uso de lower() para padronizar os textos em letras minúsculas.
# - Exclusão de textos vazios após a normalização.
# - Percurso dos dados realizado uma única vez.
# - Retorno consistente como list[str], mesmo quando não houver dados válidos.