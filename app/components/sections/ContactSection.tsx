'use client';

import React from 'react';
import { motion } from 'framer-motion';
import Button from '../ui/Button';

/**
 * Contact Section
 * Call to action with contact information
 */
const ContactSection: React.FC = () => {
  const containerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: { staggerChildren: 0.15, delayChildren: 0.2 },
    },
  };

  const itemVariants = {
    hidden: { opacity: 0, y: 20 },
    visible: {
      opacity: 1,
      y: 0,
      transition: { duration: 0.6 },
    },
  };

  return (
    <section className="py-20 md:py-32 border-t border-dark-border">
      <div className="container-max">
        <motion.div
          initial="hidden"
          whileInView="visible"
          viewport={{ once: true, margin: '-100px' }}
          variants={containerVariants}
          className="max-w-3xl mx-auto text-center"
        >
          {/* Section Header */}
          <motion.h2
            className="text-5xl md:text-7xl font-bold text-light-text mb-16 md:mb-20"
            style={{ letterSpacing: '0.08em' }}
            variants={itemVariants}
          >
            Let's Work Together
          </motion.h2>

          {/* Message */}
          <motion.p
            className="text-light-muted text-base md:text-lg leading-relaxed mb-12 font-light"
            variants={itemVariants}
          >
            I'm always interested in hearing about new projects and opportunities.
            Whether you need help with data systems, web development, or strategic consulting,
            feel free to reach out.
          </motion.p>

          {/* Contact Info */}
          <motion.div className="space-y-8 mb-12" variants={itemVariants}>
            <div>
              <p className="text-sm text-light-muted uppercase tracking-wide font-semibold mb-2">Email</p>
              <a
                href="mailto:karthikhv018@gmail.com"
                className="text-2xl md:text-3xl font-bold text-light-text hover:text-light-muted transition-colors"
              >
                karthikhv018@gmail.com
              </a>
            </div>
            <div>
              <p className="text-sm text-light-muted uppercase tracking-wide font-semibold mb-2">Phone</p>
              <a
                href="tel:+49015511220556"
                className="text-2xl md:text-3xl font-bold text-light-text hover:text-light-muted transition-colors"
              >
                +49 015511220556
              </a>
            </div>
          </motion.div>

          {/* Social Links */}
          <motion.div
            className="flex flex-col sm:flex-row items-center justify-center gap-6 md:gap-8 mb-12"
            variants={itemVariants}
          >
            <a
              href="https://github.com/karthikhv"
              target="_blank"
              rel="noopener noreferrer"
              className="text-light-text font-semibold border-b border-transparent hover:border-light-text transition-all duration-300"
            >
              GitHub
            </a>
            <a
              href="https://linkedin.com/in/karthikhv018"
              target="_blank"
              rel="noopener noreferrer"
              className="text-light-text font-semibold border-b border-transparent hover:border-light-text transition-all duration-300"
            >
              LinkedIn
            </a>
            <a
              href="https://karthikhv.netlify.app/"
              target="_blank"
              rel="noopener noreferrer"
              className="text-light-text font-semibold border-b border-transparent hover:border-light-text transition-all duration-300"
            >
              Website
            </a>
          </motion.div>

          {/* CTA Button */}
          <motion.div variants={itemVariants}>
            <Button
              label="Send Me an Email"
              href="mailto:karthikhv018@gmail.com"
              variant="primary"
              size="lg"
            />
          </motion.div>
        </motion.div>
      </div>
    </section>
  );
};

export default ContactSection;
