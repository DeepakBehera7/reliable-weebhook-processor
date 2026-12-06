import type { ReactNode } from 'react';

export const metadata = { title: 'Webhook Processor - Operations' };

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en">
      <body
        style={{
          fontFamily: 'ui-sans-serif, system-ui, sans-serif',
          margin: 0,
          padding: '20px 24px',
          color: '#1f2328',
          background: '#f6f8fa',
          fontSize: 14,
        }}
      >
        {children}
      </body>
    </html>
  );
}
