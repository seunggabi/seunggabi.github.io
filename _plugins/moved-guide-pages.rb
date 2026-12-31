# frozen_string_literal: true

require 'erb'

# The lawsuit guide moved from /self-lawsuit-kr/ to its own domain. GitHub Pages has no redirect rules,
# so every old address gets a small page that sends the reader to the same page at the new address.
class MovedGuidePages < Jekyll::Generator
  safe true

  def generate(site)
    (site.data['moved_guide_pages'] || []).each do |path|
      dir, name = path.empty? || path.end_with?('/') ? [path, 'index.html'] : [File.dirname(path), File.basename(path)]
      to = 'https://pro-se.seunggabi.com/' + path.split('/', -1).map { |s| ERB::Util.url_encode(s) }.join('/')
      page = Jekyll::PageWithoutAFile.new(site, site.source, File.join('self-lawsuit-kr', dir), name)
      page.data.merge!('layout' => nil, 'sitemap' => false, 'title' => nil)
      page.content = <<~HTML
        <!DOCTYPE html>
        <html lang="ko">
        <meta charset="utf-8">
        <title>주소가 바뀌었습니다</title>
        <link rel="canonical" href="#{to}">
        <script>location.replace("#{to}" + location.search + location.hash)</script>
        <meta http-equiv="refresh" content="0; url=#{to}">
        <p>주소가 바뀌었습니다. <a href="#{to}">새 주소로 가기</a></p>
        </html>
      HTML
      site.pages << page
    end
  end
end
