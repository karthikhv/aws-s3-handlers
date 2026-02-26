'use client';

import React from 'react';
import { motion } from 'framer-motion';

/**
 * Footer Component
 * Minimal footer with spaced typography
 */
const Footer: React.FC = () => {
  const currentYear = new Date().getFullYear();

  const footerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: { staggerChildren: 0.1, delayChildren: 0.2 },
    },
  };

  const itemVariants = {
    hidden: { opacity: 0 },
    visible: { opacity: 1, transition: { duration: 0.6 } },
  };

  return (
    <footer className="border-t border-dark-border bg-dark-bg py-16 md:py-20">
      <motion.div
        className="container-max"
        initial="hidden"
        whileInView="visible"
        viewport={{ once: true }}
        variants={footerVariants}
      >
        <div className="grid grid-cols-1 md:grid-cols-3 gap-12 mb-12">
          {/* Brand */}
          <motion.div variants={itemVariants}>
            <h3
              className="text-2xl font-bold text-light-text mb-2"
              style={{ letterSpacing: '0.08em' }}
            >
              karthik hv
            </h3>
            <p className="text-light-muted text-sm font-light">
              Data Analyst & Web Developer
              <br />
              Based in Berlin, Germany
            </p>
          </motion.div>

          {/* Quick Links */}
          <motion.div variants={itemVariants}>
            <h4 className="text-sm font-semibold text-light-text uppercase tracking-wide mb-4">
              Navigation
            </h4>
            <ul className="space-y-2 text-sm text-light-muted font-light">
              <li>
                <a href="#about" className="hover:text-light-text transition-colors">
                  About
                </a>
              </li>
              <li>
                <a href="#work" className="hover:text-light-text transition-colors">
                  Work
                </a>
              </li>
              <li>
                <a href="mailto:karthikhv018@gmail.com" className="hover:text-light-text transition-colors">
                  Contact
                </a>
              </li>
            </ul>
          </motion.div>

          {/* Social */}
          <motion.div variants={itemVariants}>
            <h4 className="text-sm font-semibold text-light-text uppercase tracking-wide mb-4">
              Social
            </h4>
            <ul className="space-y-2 text-sm text-light-muted font-light">
              <li>
                <a
                  href="https://github.com/karthikhv"
                  target="_blank"
                  rel="noopener noreferrer"
                  className="hover:text-light-text transition-colors"
                >
                  GitHub
                </a>
              </li>
              <li>
                <a
                  href="https://linkedin.com/in/karthikhv018"
                  target="_blank"
                  rel="noopener noreferrer"
                  className="hover:text-light-text transition-colors"
                >
                  LinkedIn
                </a>
              </li>
              <li>
                <a
                  href="https://karthikhv.netlify.app/"
                  target="_blank"
                  rel="noopener noreferrer"
                  className="hover:text-light-text transition-colors"
                >
                  Website
                </a>
              </li>
            </ul>
          </motion.div>
        </div>

        {/* Divider */}
        <div className="border-t border-dark-border pt-8">
          <motion.p
            className="text-center text-sm text-light-muted font-light"
            variants={itemVariants}
          >
            © {currentYear} Karthik Hollenakoppa Veerabhadrappa. All rights reserved.
            <br />
            Designed & built with Next.js + Tailwind CSS + Framer Motion.
          </motion.p>
        </div>
      </motion.div>
    </footer>
  );
};

export default Footer;
