export function illustrationUrl(articleId: number, checksum: string): string {
  return `https://cybernews.jasondaemon.net/illustrations/${articleId}/hero.webp?v=${encodeURIComponent(checksum)}`;
}
