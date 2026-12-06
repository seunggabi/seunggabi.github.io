---
icon: fas fa-feather
order: 3
title: Essay
---

일하면서 붙잡고 있는 생각과 원칙을 적는다.

{% assign essays = site.posts | where_exp: "post", "post.categories contains 'Essay'" %}
<ul>
{% for post in essays %}
  <li><a href="{{ post.url | relative_url }}">{{ post.title }}</a> <span class="text-muted small">{{ post.date | date: "%Y-%m-%d" }}</span>{% if post.description %}<br><span class="small">{{ post.description }}</span>{% endif %}</li>
{% endfor %}
</ul>
