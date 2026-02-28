import type { Metadata } from 'next';
import Navigation from './components/Navigation';
import Footer from './components/Footer';
import ScrollProgress from './components/ScrollProgress';
import SmoothScrollProvider from './components/SmoothScrollProvider';
import PageTransitionWrapper from './components/PageTransitionWrapper';
import './styles/globals.css';

// Uncomment for Vercel Analytics
// import { Analytics } from '@vercel/analytics/react';

export const metadata: Metadata = {
  title: 'Karthik HV | Data Analyst & Web Developer',
  description:
    'Karthik HV - Data Analyst and Web Developer based in Berlin. Specializing in scalable data systems, analytics platforms, and high-performance web experiences.',
  keywords: [
    'Data Analyst',
    'Web Developer',
    'Data Science',
    'ETL',
    'Analytics',
    'React',
    'Next.js',
    'Python',
    'Berlin',
  ],
  authors: [{ name: 'Karthik HV', url: 'https://karthikhv.netlify.app' }],
  creator: 'Karthik HV',
  openGraph: {
    type: 'website',
    locale: 'en_US',
    url: 'https://karthikhv.com',
    siteName: 'Karthik HV',
    title: 'Karthik HV | Data Analyst & Web Developer',
    description:
      'Data Analyst and Web Developer specializing in scalable data systems and web experiences.',
    images: [
      {
        url: 'https://karthikhv.com/og-image.jpg',
        width: 1200,
        height: 630,
        alt: 'Karthik HV',
      },
    ],
  },
  twitter: {
    card: 'summary_large_image',
    title: 'Karthik HV | Data Analyst & Web Developer',
    description:
      'Data Analyst and Web Developer specializing in scalable data systems and web experiences.',
    creator: '@karthikhv',
  },
  viewport: {
    width: 'device-width',
    initialScale: 1,
    maximumScale: 5,
  },
  robots: {
    index: true,
    follow: true,
    'max-image-preview': 'large',
    'max-snippet': -1,
    'max-video-preview': -1,
  },
};

export default function RootLayout({
  children,
}: {
  children: React.ReactNode;
}) {
  return (
    <html lang="en" className="">
      <head>
        {/* Preconnect to external domains */}
        <link rel="preconnect" href="https://fonts.googleapis.com" />
        <link rel="preconnect" href="https://fonts.gstatic.com" crossOrigin="anonymous" />

        {/* Favicons */}
        <link rel="icon" href="/favicon.ico" />
        <link rel="apple-touch-icon" href="/apple-touch-icon.png" />

        {/* Additional Meta Tags */}
        <meta charSet="utf-8" />
        <meta httpEquiv="x-ua-compatible" content="ie=edge" />
        <meta name="theme-color" content="#0a0a0a" />
      </head>
      <body className="bg-dark-bg text-light-text overflow-x-hidden relative">
        <SmoothScrollProvider />
        <ScrollProgress />
        <Navigation />
        <PageTransitionWrapper>
          {children}
        </PageTransitionWrapper>
        <Footer />
        {/* Uncomment for analytics */}
        {/* <Analytics /> */}
      </body>
    </html>
  );
}
