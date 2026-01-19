import { defineConfig } from 'vitepress'

export default defineConfig({
  title: 'pusher-server',
  description: 'High-performance Pusher-protocol WebSocket server in Rust',

  head: [
    ['meta', { name: 'theme-color', content: '#e44d26' }],
    ['meta', { name: 'og:type', content: 'website' }],
    ['meta', { name: 'og:description', content: 'Drop-in Pusher-compatible WebSocket server built for 1M+ concurrent connections' }],
  ],

  themeConfig: {
    logo: '🔌',
    siteTitle: 'pusher-server',

    nav: [
      { text: 'Guide', link: '/guide/introduction' },
      { text: 'API Reference', link: '/api/rest-api' },
      { text: 'Advanced', link: '/advanced/redis-scaling' },
      { text: 'Clients', link: '/clients/javascript' },
      {
        text: 'v0.3.0',
        items: [
          { text: 'Changelog', link: '/guide/changelog' },
        ],
      },
    ],

    sidebar: {
      '/guide/': [
        {
          text: 'Getting Started',
          items: [
            { text: 'Introduction', link: '/guide/introduction' },
            { text: 'Quick Start', link: '/guide/quick-start' },
            { text: 'Configuration', link: '/guide/configuration' },
            { text: 'Deployment', link: '/guide/deployment' },
            { text: 'Changelog', link: '/guide/changelog' },
          ],
        },
      ],
      '/api/': [
        {
          text: 'API Reference',
          items: [
            { text: 'REST API', link: '/api/rest-api' },
            { text: 'WebSocket Protocol', link: '/api/websocket-protocol' },
            { text: 'Authentication', link: '/api/authentication' },
            { text: 'Channels', link: '/api/channels' },
          ],
        },
      ],
      '/advanced/': [
        {
          text: 'Advanced',
          items: [
            { text: 'Redis & Horizontal Scaling', link: '/advanced/redis-scaling' },
            { text: 'Webhooks', link: '/advanced/webhooks' },
            { text: 'Observability', link: '/advanced/observability' },
            { text: 'Rate Limiting', link: '/advanced/rate-limiting' },
          ],
        },
      ],
      '/clients/': [
        {
          text: 'Client Integration',
          items: [
            { text: 'JavaScript / Browser', link: '/clients/javascript' },
            { text: 'Laravel / PHP', link: '/clients/laravel' },
            { text: 'Server-Side Publishing', link: '/clients/server-side' },
          ],
        },
      ],
    },

    socialLinks: [
      { icon: 'github', link: 'https://github.com/anilkumarthakur60/rust-socket' },
    ],

    footer: {
      message: 'Released under the MIT License.',
      copyright: 'Copyright © 2025 pusher-server contributors',
    },

    search: {
      provider: 'local',
    },

    editLink: {
      pattern: 'https://github.com/anilkumarthakur60/rust-socket/edit/main/docs/:path',
      text: 'Edit this page on GitHub',
    },
  },
})
