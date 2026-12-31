# frozen_string_literal: true

# Category, tag and paginated list pages have no text of their own, so all of them shared the site description.
# Give each one a description that says what it lists, and give the home page a title that says what the blog is about.
module SearchDescriptions
  module_function

  def titles(posts, limit)
    posts.first(limit).map { |p| p.data['title'] }.join(', ')
  end

  def archive(page)
    kind = page.type == 'tag' ? '태그' : '분류'
    "#{page.title} #{kind}의 글 #{page.posts.size}편. #{titles(page.posts, 3)}"
  end

  def home_title(site, page)
    number = page.pager&.page.to_i
    base = "#{site.config['title']} | #{site.config['tagline']}"
    number > 1 ? "#{base} (#{number}쪽)" : base
  end
end

Jekyll::Hooks.register :site, :pre_render do |site|
  site.pages.each do |page|
    if defined?(Jekyll::Archives::Archive) && page.is_a?(Jekyll::Archives::Archive)
      page.data['description'] ||= SearchDescriptions.archive(page)
    elsif page.pager && page.pager.page > 1
      page.data['description'] ||= "글 목록 #{page.pager.page}쪽. #{SearchDescriptions.titles(page.pager.posts, 3)}"
    end
  end
end

# The theme prints only the site name as the home <title>, and jekyll-seo-tag repeats it in the share titles.
Jekyll::Hooks.register :pages, :post_render do |page|
  next unless page.data['layout'] == 'home'

  name = page.site.config['title']
  title = SearchDescriptions.home_title(page.site, page)
  page.output = page.output
                    .sub(%r{<title>\s*#{Regexp.escape(name)}\s*</title>}) { "<title>#{title}</title>" }
                    .gsub(/((?:og|twitter):title" content=")#{Regexp.escape(name)}"/) { "#{Regexp.last_match(1)}#{title}\"" }
end
