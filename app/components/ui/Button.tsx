'use client';

import React from 'react';
import { motion } from 'framer-motion';

interface ButtonProps {
  label: string;
  href?: string;
  onClick?: () => void;
  variant?: 'primary' | 'secondary';
  size?: 'sm' | 'md' | 'lg';
  isExternal?: boolean;
}

/**
 * Button Component
 * Minimal, elegant button with hover and focus states
 * Supports both internal links and external links
 */
const Button: React.FC<ButtonProps> = ({
  label,
  href,
  onClick,
  variant = 'primary',
  size = 'md',
  isExternal = false,
}) => {
  const baseStyles = 'font-semibold transition-all duration-300 ease-out inline-block';

  const variants = {
    primary: 'border border-light-text text-light-text hover:bg-light-text hover:text-dark-bg',
    secondary: 'border border-light-muted text-light-muted hover:border-light-text hover:text-light-text',
  };

  const sizes = {
    sm: 'px-4 py-2 text-sm',
    md: 'px-6 py-3 text-base',
    lg: 'px-8 py-4 text-lg',
  };

  const buttonClasses = `${baseStyles} ${variants[variant]} ${sizes[size]}`;

  if (href) {
    return (
      <motion.a
        href={href}
        className={buttonClasses}
        target={isExternal ? '_blank' : '_self'}
        rel={isExternal ? 'noopener noreferrer' : ''}
        whileHover={{ scale: 1.05 }}
        whileTap={{ scale: 0.95 }}
      >
        {label}
      </motion.a>
    );
  }

  return (
    <motion.button
      className={buttonClasses}
      onClick={onClick}
      whileHover={{ scale: 1.05 }}
      whileTap={{ scale: 0.95 }}
    >
      {label}
    </motion.button>
  );
};

export default Button;
