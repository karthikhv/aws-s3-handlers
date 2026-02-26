'use client';

import React, { useState, useEffect } from 'react';
import { motion } from 'framer-motion';
import Link from 'next/link';

/**
 * Navigation Component
 * Minimal navbar matching Nick Velten's style
 */
const Navigation: React.FC = () => {
  const [isScrolled, setIsScrolled] = useState(false);

  useEffect(() => {
    const handleScroll = () => {
      setIsScrolled(window.scrollY > 50);
    };

    window.addEventListener('scroll', handleScroll);
    return () => window.removeEventListener('scroll', handleScroll);
  }, []);

  const navItems = [
    { label: 'About', href: '#about' },
    { label: 'Work', href: '#work' },
  ];

  return (
    <motion.nav
      className={`fixed top-0 left-0 right-0 z-50 transition-all duration-300 ${
        isScrolled ? 'bg-dark-bg/95 backdrop-blur border-b border-dark-border' : 'bg-transparent'
      }`}
      initial={{ opacity: 0, y: -20 }}
      animate={{ opacity: 1, y: 0 }}
      transition={{ duration: 0.5, delay: 0.2 }}
    >
      <div className="container-max flex items-center justify-between h-20">
        {/* Logo - Spaced Typography */}
        <motion.div whileHover={{ scale: 1.05 }} whileTap={{ scale: 0.95 }}>
          <Link
            href="/"
            className="text-lg font-bold text-light-text hover:text-light-muted transition-colors"
            style={{ letterSpacing: '0.1em' }}
          >
            KH
          </Link>
        </motion.div>

        {/* Nav Items - Hidden on Mobile */}
        <div className="hidden md:flex items-center gap-12">
          {navItems.map((item, i) => (
            <motion.a
              key={i}
              href={item.href}
              className="text-sm font-semibold text-light-muted hover:text-light-text transition-colors uppercase tracking-wide"
              whileHover={{ y: -2 }}
            >
              {item.label}
            </motion.a>
          ))}
        </div>

        {/* CTA Button */}
        <motion.a
          href="mailto:karthikhv018@gmail.com"
          className="text-sm font-semibold text-light-text border border-light-text px-4 py-2 rounded hover:bg-light-text hover:text-dark-bg transition-all duration-300"
          whileHover={{ scale: 1.05 }}
          whileTap={{ scale: 0.95 }}
        >
          Contact
        </motion.a>
      </div>
    </motion.nav>
  );
};

export default Navigation;
