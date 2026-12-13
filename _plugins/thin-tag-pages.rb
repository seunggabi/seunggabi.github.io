# frozen_string_literal: true

# Keep single-post tag pages out of sitemap.xml (jekyll-sitemap skips pages with `sitemap: false`).
# Their <meta robots noindex> lives in _includes/metadata-hook.html.
Jekyll::Hooks.register :site, :pre_render do |site|
  next unless defined?(Jekyll::Archives::Archive)

  site.pages.each do |p|
    p.data['sitemap'] = false if p.is_a?(Jekyll::Archives::Archive) && p.type == 'tag' && p.posts.size < 2
  end
end
