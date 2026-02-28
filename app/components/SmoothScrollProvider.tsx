'use client';

import { useEffect } from 'react';
import Lenis from '@studio-freight/lenis';

/**
 * Smooth Scroll Provider
 * Initializes Lenis on the client side only
 */
export default function SmoothScrollProvider() {
  useEffect(() => {
    // cast to any because type definitions are outdated
    const lenis = new Lenis({
      duration: 1.2,
      lerp: 0.1,
    } as any);
    function raf(time: number) {
      lenis.raf(time);
      requestAnimationFrame(raf);
    }
    requestAnimationFrame(raf);
    return () => lenis.destroy();
  }, []);

  return null;
}
