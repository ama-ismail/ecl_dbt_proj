{# ----------------------------------------------------------------------------
   dm_reserves_metrics — динамический список метрик f_* для витрины dm_reserves_chk,
   построенный ИЗ ГРАФА ЗАВИСИМОСТЕЙ dbt (а не хардкодом). Возвращает список троек
   (имя_модели, грань, relation) в ТОПОЛОГИЧЕСКОМ порядке (порядок формирования по lineage).

   relation — готовое полное имя реляции из манифеста (node.relation_name). Используется
   в join'ах ВМЕСТО ref(): dbt запрещает динамические ref() (они не видны на parse →
   "ref() within a conditional block"), а relation_name обходит это и резолвится на execute.

   Добавление/удаление любой модели f_* автоматически меняет состав витрины —
   правки списка не требуется.

   Грань (deal/cli) выводится из config.unique_key модели: если в ключе есть cli_id —
   метрика клиентская (джойн по клиенту), иначе — по сделке.

   exclude — узлы, которые НЕ выносятся колонками: база (f_lnk_client_deal) и
   промежуточные f_* без собственной метрики (f_pledge — детализация залога, грань dea).

   ВАЖНО: graph заполнен только на фазе execute. На parse возвращает [] — поэтому
   зависимости DAG этой витрины задаются СТАТИЧЕСКИМИ якорями в самой модели
   (f_lnk_client_deal + f_reserves_amount), а не отсюда.
---------------------------------------------------------------------------- #}
{% macro dm_reserves_metrics(exclude=['f_lnk_client_deal', 'f_pledge']) %}
  {% set ordered = [] %}
  {% set fmap = {} %}
  {% if execute %}
    {# 1) модели-метрики f_* этого проекта (кроме exclude) #}
    {% for node in graph.nodes.values()
         if node.resource_type == 'model'
         and node.package_name == project_name
         and node.name.startswith('f_')
         and node.name not in exclude %}
      {% do fmap.update({node.name: node}) %}
    {% endfor %}
    {% set names = fmap.keys() | list %}
    {# 2) топосортировка (Kahn): не более N проходов; внутри прохода — по алфавиту #}
    {% for _ in range(names | length) %}
      {% for n in names | sort if n not in ordered %}
        {% set ns = namespace(blocked=false) %}
        {% for uid in fmap[n].depends_on.nodes %}
          {% set pn = uid.split('.') | last %}
          {% if pn in fmap and pn not in ordered %}{% set ns.blocked = true %}{% endif %}
        {% endfor %}
        {% if not ns.blocked %}{% do ordered.append(n) %}{% endif %}
      {% endfor %}
    {% endfor %}
  {% endif %}
  {# 3) (имя, грань, relation) — грань из unique_key, relation из манифеста #}
  {% set result = [] %}
  {% for n in ordered %}
    {% set uk = fmap[n].config.unique_key %}
    {% set uk_str = (uk | join(',')) if (uk is iterable and uk is not string) else (uk | string) %}
    {% set grain = 'cli' if 'cli_id' in uk_str else 'deal' %}
    {% do result.append((n, grain, fmap[n].relation_name)) %}
  {% endfor %}
  {{ return(result) }}
{% endmacro %}
