'use client';

import React from 'react';
import { motion } from 'framer-motion';
import MagneticButton from '../MagneticButton';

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
          className="max-w-3xl mx-auto text-center space-y-12"
        >
          {/* Section Header */}
          <motion.h2
            className="text-[clamp(3rem,8vw,6rem)] font-bold text-light-text"
            style={{ letterSpacing: '0.08em' }}
            variants={itemVariants}
          >
            Let's Work Together
          </motion.h2>

          {/* Underline message */}
          <motion.p
            className="text-light-muted text-lg md:text-xl leading-relaxed font-light"
            variants={itemVariants}
          >
            I'm always interested in hearing about new projects and opportunities.
            Whether you need help with data systems, web development, or strategic consulting,
            feel free to reach out.
          </motion.p>

          {/* Magnetic CTA */}
          <motion.div variants={itemVariants}>
            <MagneticButton
              className="text-lg font-semibold text-light-text border border-light-text px-8 py-4 rounded-md animate-pulse hover:animate-none"
              onClick={() => (window.location.href = 'mailto:karthikhv018@gmail.com')}
              style={{ position: 'relative' }}
            >
              <span className="relative z-10">Email Me →</span>
              <span className="absolute inset-0 bg-gradient-to-r from-gray-400 to-white opacity-0 group-hover:opacity-30 transition-opacity" />
            </MagneticButton>
          </motion.div>
        </motion.div>
      </div>
    </section>
  );
};

export default ContactSection;
